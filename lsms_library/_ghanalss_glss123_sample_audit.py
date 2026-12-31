"""Read-only diagnostics for GhanaLSS GLSS1--3 sample & labor key audits.

Covers the three GH #1008 follow-up investigations without mutating any served
table, cluster assignment, or sample membership:

* GH #1142 (GLSS3 ``1991-92``):
  - Detects duplicate top-level YAML keys (pinning the removal of the dead
    duplicate ``sample:`` block in ``1991-92/_/data_info.yml``).
  - Measures the 29 interviewed households in ``S0A.DTA`` / ``S1.DTA``
    (4,552 households, 366 clusters) absent from ``POV_GH.DTA`` (4,523
    households, 365 clusters), separating households in ``POV_GH``-present
    clusters (19 households across 14 clusters) from clusters completely
    absent from ``POV_GH.DTA`` (10 households in cluster ``3743``).
  - Checks within-cluster constancy of ``region``, ``loc2`` (``Rural``),
    ``loc3``, ``loc5``, ``ez``, and ``weight`` across all ``POV_GH`` clusters,
    summarizes module participation across ``1991-92/Data/*.DTA``, and checks
    ``Community/cs1.dta`` overlap and region/rural agreement.

* GH #1139 (GLSS1 ``1987-88`` & GLSS2 ``1988-89``):
  - Enumerates cover-only ``Y00A.DAT`` households absent from the roster
    (``Y01A.DAT``) and Section 12 food modules (``Y12A.DAT`` / ``Y12B.DAT``),
    scans every HID-bearing ``.DAT`` file in the wave for them, and classifies
    each row into ``completed_cover_miskey_candidate`` (complete two-round
    interview metadata, ``REPLACED`` blank), ``replaced_nonrespondent_stub``
    (``REPLACED`` non-null, blank interview/Round-2 fields), or
    ``unlocated_nonrespondent_stub`` (``LOC == 2``).
  - Compares cover-page staff/date/replacement fields against candidate
    non-cover households (such as ``114518`` vs ``114519`` and ``260605`` vs
    ``220629``).

* GH #1138 (GLSS1 ``1987-88`` & GLSS2 ``1988-89``):
  - Audits ``labor`` households absent from ``sample`` (``1988-89`` cluster
    ``2198`` in ``Y05B1.DAT`` and ``1987-88`` household ``112516`` in
    ``Y05E1.DAT``).
  - Tests whether any genuine ``Y01A`` cluster lacks ``Y05B1`` records or has
    ``Y05E1`` ``OCCMSWK == 1`` shortfalls, scores every genuine cluster on
    ``(NH, PID)`` overlap and occupation match, and checks multi-file presence
    (``PRICE.DAT``, ``ZSCOREH.DAT``, ``Y16A.DAT``, ``Y16B.DAT``).
"""
from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd
import yaml

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# YAML hygiene (#1142)
# ---------------------------------------------------------------------------

def find_duplicate_yaml_top_keys(source: str | Path) -> list[str]:
    """Return sorted duplicate top-level mapping keys in a YAML document.

    Parameters
    ----------
    source : str | Path
        Either a filesystem path to a YAML file or raw YAML text (treated as a
        path when ``isinstance(source, Path)`` or when a single-line string
        points to an existing file).
    """
    if isinstance(source, Path):
        text = source.read_text(encoding="utf-8")
    elif "\n" not in source and Path(source).is_file():
        text = Path(source).read_text(encoding="utf-8")
    else:
        text = source

    node = yaml.compose(text)
    if node is None or not isinstance(node, yaml.MappingNode):
        return []
    keys = [k.value for k, _ in node.value]
    counts = Counter(keys)
    return sorted(k for k, n in counts.items() if n > 1)


# ---------------------------------------------------------------------------
# Issue #1142 -- GLSS3 (1991-92) sample coverage & cluster constancy
# ---------------------------------------------------------------------------

def _cn_key_series(df: pd.DataFrame) -> pd.Series:
    c = pd.to_numeric(df["clust"], errors="coerce")
    n = pd.to_numeric(df["nh"], errors="coerce")
    valid = c.notna() & n.notna()
    out = pd.Series(pd.NA, index=df.index, dtype="object")
    if valid.any():
        out.loc[valid] = list(
            zip(c.loc[valid].astype(int).tolist(), n.loc[valid].astype(int).tolist())
        )
    return out


def audit_glss3_sample_coverage(
    pov_df: pd.DataFrame,
    s0a_df: pd.DataFrame,
    s1_df: pd.DataFrame,
    *,
    cs1_df: pd.DataFrame | None = None,
    constancy_cols: Iterable[str] = ("region", "loc2", "loc3", "loc5", "ez", "weight"),
) -> dict[str, object]:
    """Audit GLSS3 ``POV_GH`` coverage against ``S0A``/``S1`` and check cluster constancy.

    All inputs are read-only DataFrames carrying ``clust`` and ``nh`` (and
    attribute columns on ``pov_df``). Nothing is mutated.
    """
    k_pov = set(_cn_key_series(pov_df).dropna())
    k_s0a = set(_cn_key_series(s0a_df).dropna())
    k_s1 = set(_cn_key_series(s1_df).dropna())

    missing_keys = sorted(k_s0a - k_pov)
    missing_set = set(missing_keys)
    pov_clusters = set(pd.to_numeric(pov_df["clust"], errors="coerce").dropna().astype(int))

    in_pov_cluster_hhs = sorted(k for k in missing_keys if k[0] in pov_clusters)
    outside_pov_cluster_hhs = sorted(k for k in missing_keys if k[0] not in pov_clusters)

    s1_keys = _cn_key_series(s1_df)
    missing_s1_rows = int(s1_keys.isin(missing_set).sum())
    in_pov_s1_rows = int(s1_keys.isin(set(in_pov_cluster_hhs)).sum())
    outside_pov_s1_rows = int(s1_keys.isin(set(outside_pov_cluster_hhs)).sum())

    cluster_sizes = pov_df.groupby("clust").size()
    constancy: dict[str, dict[str, int]] = {}
    for col in constancy_cols:
        if col not in pov_df.columns:
            continue
        nu = pov_df.groupby("clust")[col].nunique(dropna=False)
        constancy[col] = {
            "nunique_overall": int(pov_df[col].nunique(dropna=False)),
            "nulls": int(pov_df[col].isna().sum()),
            "mixed_clusters": int((nu > 1).sum()),
        }

    cluster_rows = []
    for cl in sorted({k[0] for k in missing_keys}):
        nhs = sorted(n for c, n in missing_keys if c == cl)
        n_s0a = int((pd.to_numeric(s0a_df["clust"], errors="coerce") == cl).sum())
        pov_sub = pov_df[pd.to_numeric(pov_df["clust"], errors="coerce") == cl]
        n_s1_miss = int(s1_keys.isin({(cl, n) for n in nhs}).sum())
        cluster_rows.append({
            "clust": cl,
            "in_pov_gh": cl in pov_clusters,
            "s0a_households": n_s0a,
            "pov_households": len(pov_sub),
            "missing_households": len(nhs),
            "missing_roster_rows": n_s1_miss,
            "pov_region": (
                int(pov_sub["region"].iloc[0])
                if len(pov_sub) and "region" in pov_sub.columns and pd.notna(pov_sub["region"].iloc[0])
                else pd.NA
            ),
            "pov_loc2": (
                int(pov_sub["loc2"].iloc[0])
                if len(pov_sub) and "loc2" in pov_sub.columns and pd.notna(pov_sub["loc2"].iloc[0])
                else pd.NA
            ),
        })

    cs1_summary: dict[str, object] | None = None
    if cs1_df is not None and "clust" in cs1_df.columns:
        pov_cl = (
            pov_df.groupby("clust", as_index=False)[[c for c in ("region", "loc2", "loc3", "ez") if c in pov_df.columns]]
            .first()
        )
        cs1_cols = [c for c in ("clust", "region", "ecozone") if c in cs1_df.columns]
        merged = cs1_df[cs1_cols].merge(pov_cl, on="clust", how="left", suffixes=("_cs1", "_pov"))
        matched = merged[merged["region_pov"].notna()] if "region_pov" in merged.columns else merged.iloc[0:0]
        unmatched = merged[merged["region_pov"].isna()] if "region_pov" in merged.columns else merged
        outside_clusters = sorted({k[0] for k in outside_pov_cluster_hhs})
        outside_hits = cs1_df[pd.to_numeric(cs1_df["clust"], errors="coerce").isin(outside_clusters)]
        cs1_summary = {
            "cs1_rows": len(cs1_df),
            "cs1_unique_clusters": int(cs1_df["clust"].nunique()),
            "matched_rows": len(matched),
            "unmatched_rows": len(unmatched),
            "region_exact_agreement": (
                int((matched["region_cs1"] == matched["region_pov"]).sum())
                if "region_cs1" in matched.columns and "region_pov" in matched.columns
                else 0
            ),
            "ecozone_exact_agreement": (
                int((matched["ecozone"] == matched["ez"]).sum())
                if "ecozone" in matched.columns and "ez" in matched.columns
                else 0
            ),
            "matched_loc2_counts": (
                matched["loc2"].value_counts(dropna=False).to_dict()
                if "loc2" in matched.columns
                else {}
            ),
            "outside_pov_cluster_records": outside_hits[
                [c for c in ("clust", "region", "ecozone", "day", "month", "year") if c in outside_hits.columns]
            ].to_dict("records"),
        }

    return {
        "pov_households": len(k_pov),
        "pov_clusters": len(pov_clusters),
        "s0a_households": len(k_s0a),
        "s0a_clusters": int(pd.to_numeric(s0a_df["clust"], errors="coerce").nunique()),
        "s1_rows": len(s1_df),
        "s1_households": len(k_s1),
        "s0a_equals_s1_households": k_s0a == k_s1,
        "pov_minus_s0a": len(k_pov - k_s0a),
        "missing_households_total": len(missing_keys),
        "missing_keys": missing_keys,
        "missing_in_pov_clusters_hh": len(in_pov_cluster_hhs),
        "missing_outside_pov_clusters_hh": len(outside_pov_cluster_hhs),
        "missing_in_pov_clusters": sorted({k[0] for k in in_pov_cluster_hhs}),
        "missing_outside_pov_clusters": sorted({k[0] for k in outside_pov_cluster_hhs}),
        "missing_roster_rows_total": missing_s1_rows,
        "missing_roster_rows_in_pov_clusters": in_pov_s1_rows,
        "missing_roster_rows_outside_pov_clusters": outside_pov_s1_rows,
        "pov_cluster_size_min": int(cluster_sizes.min()) if len(cluster_sizes) else 0,
        "pov_cluster_size_max": int(cluster_sizes.max()) if len(cluster_sizes) else 0,
        "pov_singleton_clusters": int((cluster_sizes == 1).sum()) if len(cluster_sizes) else 0,
        "constancy": constancy,
        "per_cluster": pd.DataFrame(cluster_rows),
        "cs1": cs1_summary,
    }


def load_glss3_sample_audit(*, include_module_scan: bool = True) -> dict[str, object]:
    """Run the GLSS3 (``1991-92``) sample audit on the held L1 microdata."""
    w91 = countries_root() / "GhanaLSS" / "1991-92" / "Data"
    pov = get_dataframe(str(w91 / "POV_GH.DTA"), convert_categoricals=False)
    s0a = get_dataframe(str(w91 / "S0A.DTA"), convert_categoricals=False)
    s1 = get_dataframe(str(w91 / "S1.DTA"), convert_categoricals=False)
    cs1 = get_dataframe(str(w91 / "Community" / "cs1.dta"), convert_categoricals=False)
    res = audit_glss3_sample_coverage(pov, s0a, s1, cs1_df=cs1)

    if include_module_scan:
        missing_set = set(res["missing_keys"])
        in_pov_c = set(res["missing_in_pov_clusters"])
        in_set = {k for k in missing_set if k[0] in in_pov_c}
        out_set = {k for k in missing_set if k[0] not in in_pov_c}
        rows = []
        for fn in sorted(w91.glob("*.DTA.dvc")):
            path = str(fn)[:-4]
            name = Path(path).name
            df = get_dataframe(path, convert_categoricals=False)
            if "clust" not in df.columns or "nh" not in df.columns:
                continue
            if len(df) == 0:
                rows.append({
                    "file": name, "rows": 0, "total_hh": 0,
                    "missing_hh": 0, "missing_in19_hh": 0,
                    "missing_out10_hh": 0, "missing_rows": 0,
                })
                continue
            keys = _cn_key_series(df).dropna()
            kset = set(keys.tolist())
            rows.append({
                "file": name,
                "rows": len(df),
                "total_hh": len(kset),
                "missing_hh": len(kset & missing_set),
                "missing_in19_hh": len(kset & in_set),
                "missing_out10_hh": len(kset & out_set),
                "missing_rows": int(keys.isin(missing_set).sum()),
            })
        res["module_scan"] = pd.DataFrame(rows)
    return res


# ---------------------------------------------------------------------------
# Issue #1139 -- GLSS1/2 cover-only Y00A.DAT households & pair forensics
# ---------------------------------------------------------------------------

def _fmt_hid_series(s: pd.Series) -> pd.Series:
    return s.apply(format_id).astype("string")


def classify_glss12_cover_only_households(
    y00a_df: pd.DataFrame,
    y01a_df: pd.DataFrame,
    y12a_df: pd.DataFrame,
    y12b_df: pd.DataFrame,
    *,
    other_module_counts: dict[str, list[tuple[str, int]]] | None = None,
) -> pd.DataFrame:
    """Classify ``Y00A`` households absent from ``Y01A`` / ``Y12A`` / ``Y12B``.

    Each cover-only row is classified into:

    * ``completed_cover_miskey_candidate``: ``REPLACED`` is null and the cover
      record carries interview metadata (``RELIGION`` / ``LANGHD`` populated)
      and a Round 2 date (``DAY2`` populated).
    * ``replaced_nonrespondent_stub``: ``REPLACED`` is non-null and interview
      metadata / Round 2 fields are blank; records whether the replacement
      target ``CLUST*100 + REPLACED`` is present in ``Y00A`` and ``Y01A``.
    * ``unlocated_nonrespondent_stub``: ``LOC == 2`` (dwelling not located),
      ``REPLACED`` is null, and interview metadata / Round 2 fields are blank.
    * ``other_incomplete_cover``: any residual pattern.
    """
    c_ids = _fmt_hid_series(y00a_df["HID"])
    r_set = set(_fmt_hid_series(y01a_df["HID"]).dropna())
    f_set = set(_fmt_hid_series(y12a_df["HID"]).dropna()) | set(
        _fmt_hid_series(y12b_df["HID"]).dropna()
    )
    c_set = set(c_ids.dropna())
    cover_only_set = c_set - (r_set | f_set)

    y00a_by_hid = y00a_df.assign(_hid=c_ids).set_index("_hid")
    rows = []
    for hid in sorted(cover_only_set):
        row = y00a_by_hid.loc[hid]
        if isinstance(row, pd.DataFrame):
            row = row.iloc[0]
        clust = format_id(row["CLUST"])
        nh = int(float(row["NH"])) if pd.notna(row.get("NH")) else pd.NA
        loc = float(row["LOC"]) if pd.notna(row.get("LOC")) else np.nan
        has_religion = pd.notna(row.get("RELIGION"))
        has_langhd = pd.notna(row.get("LANGHD"))
        has_day2 = pd.notna(row.get("DAY2"))
        replaced = row.get("REPLACED")
        replaces = row.get("REPLACES")

        target_hid = pd.NA
        target_in_y00a = False
        target_in_y01a = False
        target_replaces = pd.NA
        if pd.notna(replaced) and clust is not None:
            target_hid = f"{clust}{int(float(replaced)):02d}"
            target_in_y00a = target_hid in c_set
            target_in_y01a = target_hid in r_set
            if target_in_y00a:
                trow = y00a_by_hid.loc[target_hid]
                if isinstance(trow, pd.DataFrame):
                    trow = trow.iloc[0]
                if pd.notna(trow.get("REPLACES")):
                    target_replaces = int(float(trow["REPLACES"]))

        if pd.isna(replaced) and has_religion and has_langhd and has_day2:
            category = "completed_cover_miskey_candidate"
        elif pd.notna(replaced) and not has_religion and not has_day2:
            category = "replaced_nonrespondent_stub"
        elif not np.isnan(loc) and int(loc) == 2 and not has_religion and not has_day2:
            category = "unlocated_nonrespondent_stub"
        else:
            category = "other_incomplete_cover"

        other_hits = (other_module_counts or {}).get(hid, [])
        rows.append({
            "hid": hid,
            "clust": clust,
            "nh": nh,
            "category": category,
            "loc": int(loc) if not np.isnan(loc) else pd.NA,
            "hhsame": int(float(row["HHSAME"])) if pd.notna(row.get("HHSAME")) else pd.NA,
            "has_religion": has_religion,
            "has_langhd": has_langhd,
            "has_round2": has_day2,
            "replaces": int(float(replaces)) if pd.notna(replaces) else pd.NA,
            "replaced_nh": int(float(replaced)) if pd.notna(replaced) else pd.NA,
            "replacement_target_hid": target_hid,
            "target_in_y00a": target_in_y00a,
            "target_in_y01a": target_in_y01a,
            "target_replaces": target_replaces,
            "other_module_count": len(other_hits),
            "other_modules": ",".join(f"{name}:{cnt}" for name, cnt in other_hits),
        })

    return pd.DataFrame(rows)


def compare_cover_to_module_pair(
    y00a_df: pd.DataFrame,
    y01a_df: pd.DataFrame,
    *,
    cover_hid: str,
    module_hid: str,
    y16a_df: pd.DataFrame | None = None,
    y16b_df: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Compare a cover-only household record against a candidate non-cover household."""
    a_ids = _fmt_hid_series(y00a_df["HID"])
    r_ids = _fmt_hid_series(y01a_df["HID"])

    c_sub = y00a_df[a_ids == str(cover_hid)]
    if c_sub.empty:
        raise ValueError(f"cover_hid {cover_hid!r} not found in Y00A")
    crow = c_sub.iloc[0]
    c_clust = format_id(crow["CLUST"])

    m_roster = y01a_df[r_ids == str(module_hid)]
    m_clust = format_id(m_roster["CLUST"].iloc[0]) if not m_roster.empty else None

    same_cluster = c_clust is not None and m_clust is not None and c_clust == m_clust
    nh_diff = (
        abs(int(float(crow["NH"])) - int(float(m_roster["NH"].iloc[0])))
        if same_cluster and not m_roster.empty and pd.notna(crow.get("NH"))
        else None
    )

    cluster_y00a_nhs = sorted(
        y00a_df.loc[y00a_df["CLUST"].apply(format_id) == c_clust, "NH"].dropna().astype(int).unique().tolist()
    )
    cluster_y01a_nhs = sorted(
        y01a_df.loc[y01a_df["CLUST"].apply(format_id) == c_clust, "NH"].dropna().astype(int).unique().tolist()
    )

    def _ymd(row_obj, d_col, m_col, y_col):
        vals = [row_obj.get(col) for col in (d_col, m_col, y_col)]
        if any(pd.isna(v) for v in vals):
            return None
        return (int(float(vals[0])), int(float(vals[1])), int(float(vals[2])))

    cover_r1_date = _ymd(crow, "DAY1", "MO1", "YR1")
    cover_r2_date = _ymd(crow, "DAY2", "MO2", "YR2")
    mod_r1_date = None
    mod_r2_date = None
    if y16a_df is not None:
        s16a = y16a_df[_fmt_hid_series(y16a_df["HID"]) == str(module_hid)]
        if not s16a.empty:
            mod_r1_date = _ymd(s16a.iloc[0], "INTDA", "INTMA", "INTYA")
    if y16b_df is not None:
        s16b = y16b_df[_fmt_hid_series(y16b_df["HID"]) == str(module_hid)]
        if not s16b.empty:
            mod_r2_date = _ymd(s16b.iloc[0], "INTDB", "INTMB", "INTYB")

    # Compare staff IDs of the cover cluster vs the module cluster (if different)
    c_staff = {
        "intid": sorted(y00a_df.loc[y00a_df["CLUST"].apply(format_id) == c_clust, "INTID"].dropna().astype(int).unique().tolist())
        if "INTID" in y00a_df.columns else [],
        "superid": sorted(y00a_df.loc[y00a_df["CLUST"].apply(format_id) == c_clust, "SUPERID"].dropna().astype(int).unique().tolist())
        if "SUPERID" in y00a_df.columns else [],
        "operid": sorted(y00a_df.loc[y00a_df["CLUST"].apply(format_id) == c_clust, "OPERID"].dropna().astype(int).unique().tolist())
        if "OPERID" in y00a_df.columns else [],
    }
    m_staff = None
    if m_clust is not None:
        m_staff = {
            "intid": sorted(y00a_df.loc[y00a_df["CLUST"].apply(format_id) == m_clust, "INTID"].dropna().astype(int).unique().tolist())
            if "INTID" in y00a_df.columns else [],
            "superid": sorted(y00a_df.loc[y00a_df["CLUST"].apply(format_id) == m_clust, "SUPERID"].dropna().astype(int).unique().tolist())
            if "SUPERID" in y00a_df.columns else [],
            "operid": sorted(y00a_df.loc[y00a_df["CLUST"].apply(format_id) == m_clust, "OPERID"].dropna().astype(int).unique().tolist())
            if "OPERID" in y00a_df.columns else [],
        }

    return {
        "cover_hid": str(cover_hid),
        "module_hid": str(module_hid),
        "cover_clust": c_clust,
        "module_clust": m_clust,
        "same_cluster": same_cluster,
        "nh_diff": nh_diff,
        "cover_has_complete_two_round": (
            pd.isna(crow.get("REPLACED"))
            and pd.notna(crow.get("RELIGION"))
            and pd.notna(crow.get("LANGHD"))
            and pd.notna(crow.get("DAY2"))
        ),
        "cover_replaced_nh": int(float(crow["REPLACED"])) if pd.notna(crow.get("REPLACED")) else None,
        "cover_replaces_nh": int(float(crow["REPLACES"])) if pd.notna(crow.get("REPLACES")) else None,
        "cover_r1_date": cover_r1_date,
        "cover_r2_date": cover_r2_date,
        "module_r1_date": mod_r1_date,
        "module_r2_date": mod_r2_date,
        "module_roster_persons": len(m_roster),
        "cover_cluster_y00a_count": len(cluster_y00a_nhs),
        "cover_cluster_y01a_count": len(cluster_y01a_nhs),
        "cover_cluster_y00a_only_nhs": sorted(set(cluster_y00a_nhs) - set(cluster_y01a_nhs)),
        "cover_cluster_y01a_only_nhs": sorted(set(cluster_y01a_nhs) - set(cluster_y00a_nhs)),
        "cover_cluster_staff": c_staff,
        "module_cluster_staff": m_staff,
    }


def load_glss12_cover_only_audit(wave: str) -> dict[str, object]:
    """Scan all HID-bearing ``.DAT`` files in GLSS1 (``1987-88``) or GLSS2 (``1988-89``)."""
    if wave not in ("1987-88", "1988-89"):
        raise ValueError(f"wave must be '1987-88' or '1988-89', got {wave!r}")
    wdir = countries_root() / "GhanaLSS" / wave / "Data"
    y00a = get_dataframe(str(wdir / "Y00A.DAT"))
    y01a = get_dataframe(str(wdir / "Y01A.DAT"))
    y12a = get_dataframe(str(wdir / "Y12A.DAT"))
    y12b = get_dataframe(str(wdir / "Y12B.DAT"))

    cover_only = sorted(
        set(_fmt_hid_series(y00a["HID"]).dropna())
        - (
            set(_fmt_hid_series(y01a["HID"]).dropna())
            | set(_fmt_hid_series(y12a["HID"]).dropna())
            | set(_fmt_hid_series(y12b["HID"]).dropna())
        )
    )
    target_set = set(cover_only)
    other_hits: dict[str, list[tuple[str, int]]] = {h: [] for h in cover_only}
    scanned_files = 0
    for fn in sorted(wdir.glob("*.DAT.dvc")):
        path = str(fn)[:-4]
        name = Path(path).name
        df = get_dataframe(path)
        hid_cols = [c for c in df.columns if c.upper() in ("HID", "HID1", "HID2")]
        if not hid_cols:
            continue
        scanned_files += 1
        if name == "Y00A.DAT":
            continue
        for col in hid_cols:
            vals = _fmt_hid_series(df[col])
            m = vals.isin(target_set)
            if m.any():
                for h, cnt in vals[m].value_counts().items():
                    other_hits[str(h)].append((name, int(cnt)))

    classified = classify_glss12_cover_only_households(
        y00a, y01a, y12a, y12b, other_module_counts=other_hits
    )
    out: dict[str, object] = {
        "wave": wave,
        "scanned_hid_files": scanned_files,
        "cover_only_count": len(classified),
        "table": classified,
    }
    y16a = get_dataframe(str(wdir / "Y16A.DAT"))
    y16b = get_dataframe(str(wdir / "Y16B.DAT"))
    if wave == "1987-88":
        out["pair_114518_114519"] = compare_cover_to_module_pair(
            y00a, y01a, cover_hid="114518", module_hid="114519", y16a_df=y16a, y16b_df=y16b
        )
    else:
        out["pair_260605_220629"] = compare_cover_to_module_pair(
            y00a, y01a, cover_hid="260605", module_hid="220629", y16a_df=y16a, y16b_df=y16b
        )
    return out


# ---------------------------------------------------------------------------
# Issue #1138 -- GLSS1/2 labor null-v orphan rows (2198 & 112516)
# ---------------------------------------------------------------------------

def score_labor_cluster_candidates(
    orphan_b1_df: pd.DataFrame,
    y01a_df: pd.DataFrame,
    y05b1_df: pd.DataFrame,
    y05e1_df: pd.DataFrame,
    *,
    orphan_cluster: str,
) -> dict[str, object]:
    """Score every genuine ``Y01A`` cluster against an orphan ``Y05B1`` cluster.

    Checks:
    1. Whether any genuine ``Y01A`` cluster has zero ``Y05B1`` rows.
    2. Whether any genuine cluster has ``Y05E1`` rows claiming
       ``OCCMSWK == 1`` ("same as 7-day main job") that are missing from
       ``Y05B1`` (which would be the signature of a mis-keyed cluster's
       missing ``Y05B1`` batch).
    3. ``(NH, PID)`` overlap and ``OCCM == OCCMY`` agreement per candidate
       cluster, alongside Hamming distance from ``orphan_cluster``.
    """
    y01a_c = y01a_df["CLUST"].apply(format_id)
    y05b1_c = y05b1_df["CLUST"].apply(format_id)
    y05e1_c = y05e1_df["CLUST"].apply(format_id)

    genuine_clusters = sorted(y01a_c.dropna().unique().tolist())
    b1_clusters = set(y05b1_c.dropna().unique().tolist())
    missing_b1_clusters = sorted(set(genuine_clusters) - b1_clusters)

    orphan_pairs = set(
        zip(
            pd.to_numeric(orphan_b1_df["NH"], errors="coerce").dropna().astype(int),
            pd.to_numeric(orphan_b1_df["PID"], errors="coerce").dropna().astype(int),
        )
    )
    orphan_occ = {
        (int(r["NH"]), int(r["PID"])): r.get("OCCM")
        for _, r in orphan_b1_df.dropna(subset=["NH", "PID"]).iterrows()
    }

    rows = []
    for cl in genuine_clusters:
        r_sub = y01a_df[y01a_c == cl]
        b_sub = y05b1_df[y05b1_c == cl]
        e_sub = y05e1_df[y05e1_c == cl]

        r_pairs = set(zip(r_sub["NH"].dropna().astype(int), r_sub["PID"].dropna().astype(int)))
        b_pairs = set(zip(b_sub["NH"].dropna().astype(int), b_sub["PID"].dropna().astype(int)))
        e_pairs = set(zip(e_sub["NH"].dropna().astype(int), e_sub["PID"].dropna().astype(int)))

        e_same = e_sub[pd.to_numeric(e_sub["OCCMSWK"], errors="coerce") == 1]
        e_same_pairs = set(
            zip(e_same["NH"].dropna().astype(int), e_same["PID"].dropna().astype(int))
        )

        occ_matches = 0
        for _, erow in e_sub.dropna(subset=["NH", "PID"]).iterrows():
            k = (int(erow["NH"]), int(erow["PID"]))
            if k in orphan_occ and pd.notna(orphan_occ[k]) and pd.notna(erow.get("OCCMY")):
                if float(orphan_occ[k]) == float(erow["OCCMY"]):
                    occ_matches += 1

        hdist = (
            sum(a != b for a, b in zip(str(cl), str(orphan_cluster)))
            if len(str(cl)) == len(str(orphan_cluster))
            else max(len(str(cl)), len(str(orphan_cluster)))
        )
        rows.append({
            "clust": cl,
            "hamming_dist": hdist,
            "y01a_hh": int(_fmt_hid_series(r_sub["HID"]).nunique()),
            "y05b1_rows": len(b_sub),
            "y05e1_rows": len(e_sub),
            "e1_same_total": len(e_same_pairs),
            "e1_same_in_b1": len(e_same_pairs & b_pairs),
            "e1_same_missing_from_b1": len(e_same_pairs - b_pairs),
            "overlap_y01a": len(orphan_pairs & r_pairs),
            "overlap_y05e1": len(orphan_pairs & e_pairs),
            "overlap_e1_same": len(orphan_pairs & e_same_pairs),
            "overlap_y05b1": len(orphan_pairs & b_pairs),
            "occ_matches": occ_matches,
        })

    cand_df = pd.DataFrame(rows)
    if not cand_df.empty:
        cand_df = cand_df.sort_values(
            ["e1_same_missing_from_b1", "overlap_e1_same", "occ_matches", "overlap_y01a"],
            ascending=False,
        ).reset_index(drop=True)

    return {
        "orphan_cluster": str(orphan_cluster),
        "orphan_rows": len(orphan_b1_df),
        "orphan_households": int(_fmt_hid_series(orphan_b1_df["HID"]).nunique()),
        "genuine_clusters_count": len(genuine_clusters),
        "y05b1_missing_genuine_clusters": missing_b1_clusters,
        "max_e1_same_missing_from_b1": (
            int(cand_df["e1_same_missing_from_b1"].max()) if not cand_df.empty else 0
        ),
        "candidates": cand_df,
    }


def audit_glss12_labor_orphans(
    sample_hids: Iterable[str],
    labor_frames: dict[str, pd.DataFrame],
) -> pd.DataFrame:
    """List labor source rows whose ``HID`` is absent from ``sample_hids``."""
    s_set = {str(h) for h in sample_hids}
    parts = []
    for slot, df in labor_frames.items():
        hids = _fmt_hid_series(df["HID"])
        mask = hids.notna() & ~hids.isin(s_set)
        if mask.any():
            sub = df.loc[mask, [c for c in ("CLUST", "NH", "HID", "PID") if c in df.columns]].copy()
            sub["hid"] = hids.loc[mask]
            sub["clust"] = sub["CLUST"].apply(format_id) if "CLUST" in sub.columns else pd.NA
            sub["job_slot"] = slot
            parts.append(sub[["job_slot", "clust", "hid", "NH", "PID"]])
    if not parts:
        return pd.DataFrame(columns=["job_slot", "clust", "hid", "NH", "PID"])
    return pd.concat(parts, ignore_index=True)


def load_glss12_labor_orphan_audit() -> dict[str, object]:
    """Run the full GH #1138 labor orphan audit on held GLSS1 & GLSS2 L1 data."""
    root = countries_root() / "GhanaLSS"

    # ---- 1988-89: cluster 2198 ----
    w88 = root / "1988-89" / "Data"
    y01a_88 = get_dataframe(str(w88 / "Y01A.DAT"))
    y05b1_88 = get_dataframe(str(w88 / "Y05B1.DAT"))
    y05e1_88 = get_dataframe(str(w88 / "Y05E1.DAT"))
    price_88 = get_dataframe(str(w88 / "PRICE.DAT"))
    zscoreh_88 = get_dataframe(str(w88 / "ZSCOREH.DAT"))
    y16a_88 = get_dataframe(str(w88 / "Y16A.DAT"))
    y16b_88 = get_dataframe(str(w88 / "Y16B.DAT"))

    b2198 = y05b1_88[y05b1_88["CLUST"].apply(format_id) == "2198"]
    c2198 = score_labor_cluster_candidates(
        b2198, y01a_88, y05b1_88, y05e1_88, orphan_cluster="2198"
    )

    zs_2198 = zscoreh_88[
        _fmt_hid_series(zscoreh_88["HID"]).str.startswith("2198").fillna(False)
    ]
    zs_y16_matches = 0
    for _, zr in zs_2198.iterrows():
        m_a = ((y16a_88["HTA"] == zr["HEIGHT"]) & (y16a_88["WTA"] == zr["WEIGHT"])).any()
        m_b = ((y16b_88["HTB"] == zr["HEIGHT"]) & (y16b_88["WTB"] == zr["WEIGHT"])).any()
        if m_a or m_b:
            zs_y16_matches += 1

    c_y01a_88 = set(y01a_88["CLUST"].apply(format_id).dropna())
    zs_non_sample_prefixes = sorted(
        set(_fmt_hid_series(zscoreh_88["HID"]).str[:4].dropna()) - c_y01a_88
    )

    c2198["price_dat_rows"] = int((price_88["CLUST"].apply(format_id) == "2198").sum())
    c2198["zscoreh_rows"] = len(zs_2198)
    c2198["zscoreh_y16_matches"] = zs_y16_matches
    c2198["zscoreh_non_sample_prefixes"] = zs_non_sample_prefixes
    c2198["industries"] = sorted(
        pd.to_numeric(b2198["INDM"], errors="coerce").dropna().astype(int).unique().tolist()
    )
    c2198["ag_industry_111_rows"] = int(
        (pd.to_numeric(b2198["INDM"], errors="coerce") == 111).sum()
    )

    # ---- 1987-88: household 112516 ----
    w87 = root / "1987-88" / "Data"
    y00a_87 = get_dataframe(str(w87 / "Y00A.DAT"))
    y01a_87 = get_dataframe(str(w87 / "Y01A.DAT"))
    y05e1_87 = get_dataframe(str(w87 / "Y05E1.DAT"))
    y16a_87 = get_dataframe(str(w87 / "Y16A.DAT"))
    y16b_87 = get_dataframe(str(w87 / "Y16B.DAT"))
    zscore_87 = get_dataframe(str(w87 / "ZSCORE.DAT"))

    c1125_y00a_nhs = sorted(
        y00a_87.loc[y00a_87["CLUST"].apply(format_id) == "1125", "NH"].dropna().astype(int).unique().tolist()
    )
    c1125_y01a_nhs = sorted(
        y01a_87.loc[y01a_87["CLUST"].apply(format_id) == "1125", "NH"].dropna().astype(int).unique().tolist()
    )
    h112516_y16a = y16a_87[_fmt_hid_series(y16a_87["HID"]) == "112516"]
    h112516_y16b = y16b_87[_fmt_hid_series(y16b_87["HID"]) == "112516"]
    h112516_y05e1 = y05e1_87[_fmt_hid_series(y05e1_87["HID"]) == "112516"]
    h112516_zscore = zscore_87[_fmt_hid_series(zscore_87["HID"]) == "112516"]

    # Check global uniqueness of PID 1's Round-1 anthropometric signature in 1987-88
    pid1_matches = 0
    if not h112516_y16a.empty:
        p1 = h112516_y16a.sort_values("PID").iloc[0]
        pid1_matches = int(
            (
                (y16a_87["AGEA"] == p1["AGEA"])
                & (y16a_87["WTA"] == p1["WTA"])
                & (y16a_87["HTA"] == p1["HTA"])
            ).sum()
        )

    return {
        "glss2_2198": c2198,
        "glss1_112516": {
            "hid": "112516",
            "clust": "1125",
            "clust_in_sample": "1125" in set(y00a_87["CLUST"].apply(format_id).dropna()),
            "clust_y00a_hh_count": len(c1125_y00a_nhs),
            "clust_y01a_hh_count": len(c1125_y01a_nhs),
            "clust_y00a_nhs": c1125_y00a_nhs,
            "clust_y01a_nhs": c1125_y01a_nhs,
            "y05e1_rows": len(h112516_y05e1),
            "y16a_rows": len(h112516_y16a),
            "y16b_rows": len(h112516_y16b),
            "zscore_rows": len(h112516_zscore),
            "y16a_pid1_global_matches": pid1_matches,
        },
    }
