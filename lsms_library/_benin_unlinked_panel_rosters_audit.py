"""Read-only audit of Benin 2021-22 households left unlinked by ``PanelHH`` (GH #1738).

Investigates the three unlinked candidate groups identified during GH #1705
(``Benin/_/CONTENTS.org``, "2026-11-13 -- Benin is a panel country"):

* **Group A (116 households)**: ``PanelHH = Non panel`` whose ``(grappe, menage)``
  key recurs in 2018-19 (96 carrying a pre-loaded 2018-19 roster via ``s01q00aa``,
  20 without one).
* **Group B (96 households)**: ``PanelHH = Non panel`` on a new ``(grappe, menage)``
  key that nevertheless carries pre-loaded ``s01q00aa`` members (out of 1,027
  new-key Non-panel households; the other 931 have zero pre-loaded members).
* **Group C (11 households)**: ``PanelHH = Panel`` whose ``(grappe, menage)`` key
  does not exist in 2018-19.

This module is strictly **read-only** and **unimported by any build path** so
that it moves 0 cache hashes (``Country._table_cache_hash``, ``Wave._input_hash``,
``build_transforms_fingerprint``).  It does not mutate ``panel_ids.json``,
``updated_ids.json``, or any served Benin table.  Demographic comparisons always
use raw questionnaire answers (``s01q01``, ``s01q02``, ``s01q03c``, and raw age
from ``s01q04a`` else interview year minus ``s01q03c``), never
``ehcvm_individu.age`` (which UEMOA back-filled from 2018-19 on panel members).

Returned detail frames contain local household keys for interactive verification
only; share aggregate counts and rates only, never raw household identifiers.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

OLD_WAVE = "2018-19"
NEW_WAVE = "2021-22"
ID_PREFIX = "E2_"

#: ``s01q00aa`` ("[NOM] est-il toujours un membre de ce ménage?"), by Stata code.
STILL_MEMBER = 1
GONE = 2

#: Exact 5-way partition (plus Group 5 preload split) on the held Benin release.
EXPECTED_PARTITION: dict[str, int] = {
    "linked": 6815,
    "panel_all_left": 63,
    "panel_no_key": 11,
    "nonpanel_recurring": 116,
    "nonpanel_new_total": 1027,
    "nonpanel_new_preload": 96,
    "nonpanel_new_nopreload": 931,
    "total": 8032,
}


def household_key(grappe: Any, menage: Any) -> str:
    """Canonical bare ``(grappe, menage)`` key matching ``Benin/_/benin.py:i``."""
    return format_id(grappe) + format_id(menage, zeropadding=3)


def _keys_from_frame(df: pd.DataFrame) -> list[str]:
    return [household_key(g, m) for g, m in zip(df["grappe"], df["menage"])]


def _interview_year(series: pd.Series, default_year: int) -> pd.Series:
    dt = pd.to_datetime(series, errors="coerce")
    return dt.dt.year.fillna(default_year).astype(int)


def _raw_age(df: pd.DataFrame) -> pd.Series:
    """Raw age: stated ``s01q04a``, else ``int_year - s01q03c`` (never ``ehcvm_individu.age``)."""
    stated = pd.to_numeric(df["s01q04a"], errors="coerce")
    birth_yr = pd.to_numeric(df["s01q03c"], errors="coerce")
    return stated.where(stated.notna(), df["int_year"] - birth_yr)


def _normalize_str_col(df: pd.DataFrame, col: str) -> pd.Series:
    if col not in df.columns:
        return pd.Series(pd.NA, index=df.index, dtype="string")
    return df[col].astype("string").str.strip()


def partition_2021_households(
    cover_18: pd.DataFrame,
    cover_21: pd.DataFrame,
    roster_21: pd.DataFrame,
) -> pd.DataFrame:
    """Partition every 2021-22 household across the 5 ``PanelHH`` x key-recurrence groups.

    Parameters
    ----------
    cover_18 : pd.DataFrame
        2018-19 cover (``s00_me_ben2018.dta``) with ``grappe`` and ``menage``.
    cover_21 : pd.DataFrame
        2021-22 cover (``s00_me_ben2021.dta``) with ``grappe``, ``menage``,
        ``PanelHH`` (categorical/string ``'Panel'`` / ``'Non panel'``), and
        optional ``s00q07d``, ``s00q07e``, ``s00q08``, ``vague``.
    roster_21 : pd.DataFrame
        2021-22 roster (``s01_me_ben2021.dta``) read by code
        (``convert_categoricals=False``) with ``grappe``, ``menage``,
        ``s01q00aa``.

    Returns
    -------
    pd.DataFrame
        One row per 2021-22 household with ``key``, ``id_2021``, ``grappe``,
        ``menage``, ``panel_hh``, ``recurs_in_2018``, ``has_preload``,
        ``all_preloaded_left``, ``group``, ``s00q07d``, ``s00q07e``,
        ``s00q08_replacement``.
    """
    if cover_18[["grappe", "menage"]].isna().any(axis=None):
        raise ValueError("2018-19 cover contains missing grappe/menage")
    if cover_21[["grappe", "menage"]].isna().any(axis=None):
        raise ValueError("2021-22 cover contains missing grappe/menage")

    keys_18_list = _keys_from_frame(cover_18)
    keys_21_list = _keys_from_frame(cover_21)
    keys_18 = set(keys_18_list)
    if len(keys_18) != len(cover_18):
        raise ValueError("2018-19 cover: (grappe, menage) is not unique")
    if len(set(keys_21_list)) != len(cover_21):
        raise ValueError("2021-22 cover: (grappe, menage) is not unique")

    flag = cover_21["PanelHH"].astype("string").str.strip()
    vocab = set(flag.dropna().unique())
    if not flag.notna().all() or not (vocab <= {"Panel", "Non panel"}):
        raise ValueError(f"Unexpected PanelHH vocabulary: {sorted(vocab)}")

    answered = roster_21[roster_21["s01q00aa"].notna()].copy()
    if len(answered):
        codes = set(pd.to_numeric(answered["s01q00aa"], errors="raise").astype(int))
        if not (codes <= {STILL_MEMBER, GONE}):
            raise ValueError(f"Unexpected s01q00aa codes: {sorted(codes)}")
        answered["_key"] = _keys_from_frame(answered)
        pre_keys = set(answered["_key"])
        gone_series = (
            pd.to_numeric(answered["s01q00aa"]).astype(int).eq(GONE)
            .groupby(answered["_key"]).all()
        )
        gone_keys = set(gone_series[gone_series].index)
    else:
        pre_keys = set()
        gone_keys = set()

    out = pd.DataFrame({
        "key": keys_21_list,
        "id_2021": [ID_PREFIX + k for k in keys_21_list],
        "grappe": cover_21["grappe"].astype(int).to_numpy(),
        "menage": cover_21["menage"].astype(int).to_numpy(),
        "panel_hh": flag.to_numpy(),
    })
    out["recurs_in_2018"] = out["key"].isin(keys_18)
    out["has_preload"] = out["key"].isin(pre_keys)
    out["all_preloaded_left"] = out["key"].isin(gone_keys)

    is_panel = out["panel_hh"].eq("Panel")
    recurs = out["recurs_in_2018"]
    all_left = out["all_preloaded_left"]
    has_pre = out["has_preload"]

    groups = np.select(
        [
            is_panel & recurs & ~all_left,
            is_panel & recurs & all_left,
            is_panel & ~recurs,
            ~is_panel & recurs,
            ~is_panel & ~recurs & has_pre,
            ~is_panel & ~recurs & ~has_pre,
        ],
        [
            "linked",
            "panel_all_left",
            "panel_no_key",
            "nonpanel_recurring",
            "nonpanel_new_preload",
            "nonpanel_new_nopreload",
        ],
        default="unclassified",
    )
    out["group"] = pd.Series(groups, dtype="string")
    out["s00q07d"] = _normalize_str_col(cover_21, "s00q07d").to_numpy()
    out["s00q07e"] = _normalize_str_col(cover_21, "s00q07e").to_numpy()
    q08 = _normalize_str_col(cover_21, "s00q08")
    out["s00q08_replacement"] = q08.str.contains("remplacement", case=False, na=False).to_numpy()
    if "vague" in cover_21.columns:
        out["vague"] = pd.to_numeric(
            cover_21["vague"].astype("string").str.extract(r"(\d+)")[0], errors="coerce"
        ).to_numpy()
    return out


def summarize_partition(partition_df: pd.DataFrame) -> dict[str, int]:
    """Return exact household counts across the 5-way partition (plus Group 5 split)."""
    vc = partition_df["group"].value_counts().to_dict()
    new_pre = int(vc.get("nonpanel_new_preload", 0))
    new_nopre = int(vc.get("nonpanel_new_nopreload", 0))
    return {
        "linked": int(vc.get("linked", 0)),
        "panel_all_left": int(vc.get("panel_all_left", 0)),
        "panel_no_key": int(vc.get("panel_no_key", 0)),
        "nonpanel_recurring": int(vc.get("nonpanel_recurring", 0)),
        "nonpanel_new_total": new_pre + new_nopre,
        "nonpanel_new_preload": new_pre,
        "nonpanel_new_nopreload": new_nopre,
        "total": int(len(partition_df)),
    }


def prepare_roster_members(
    cover_18: pd.DataFrame,
    cover_21: pd.DataFrame,
    roster_18: pd.DataFrame,
    roster_21: pd.DataFrame,
) -> tuple[dict[str, dict[int, tuple]], dict[str, list[tuple]]]:
    """Build per-household member lookup tables from raw cover and roster frames.

    Returns
    -------
    hh18 : dict[str, dict[int, tuple]]
        ``{key: {s01q00a: (sex, rel, birth_year, raw_age)}}``
    hh21 : dict[str, list[tuple]]
        ``{key: [(membres__id, s01q00aa, sex, rel, birth_year, raw_age), ...]}``
    """
    c18 = cover_18.copy()
    c21 = cover_21.copy()
    c18["_key"] = _keys_from_frame(c18)
    c21["_key"] = _keys_from_frame(c21)
    iy18 = (
        _interview_year(c18["s00q23a"], 2018)
        if "s00q23a" in c18.columns
        else pd.Series(2018, index=c18.index, dtype=int)
    )
    iy21 = (
        _interview_year(c21["s00q23a"], 2021)
        if "s00q23a" in c21.columns
        else pd.Series(2021, index=c21.index, dtype=int)
    )
    iy18_map = pd.Series(iy18.to_numpy(), index=c18["_key"]).to_dict()
    iy21_map = pd.Series(iy21.to_numpy(), index=c21["_key"]).to_dict()

    r18 = roster_18.copy()
    r21 = roster_21.copy()
    r18["audit_key"] = _keys_from_frame(r18)
    r21["audit_key"] = _keys_from_frame(r21)
    r18["int_year"] = r18["audit_key"].map(iy18_map).fillna(2018).astype(int)
    r21["int_year"] = r21["audit_key"].map(iy21_map).fillna(2021).astype(int)
    r18["audit_raw_age"] = _raw_age(r18)
    r21["audit_raw_age"] = _raw_age(r21)
    r18["audit_byr"] = pd.to_numeric(r18["s01q03c"], errors="coerce")
    r21["audit_byr"] = pd.to_numeric(r21["s01q03c"], errors="coerce")

    hh18: dict[str, dict[int, tuple]] = {}
    for k, grp in r18.groupby("audit_key", sort=False):
        hh18[str(k)] = {
            int(row.s01q00a): (
                int(row.s01q01) if pd.notna(row.s01q01) else None,
                int(row.s01q02) if pd.notna(row.s01q02) else None,
                float(row.audit_byr) if pd.notna(row.audit_byr) else np.nan,
                float(row.audit_raw_age) if pd.notna(row.audit_raw_age) else np.nan,
            )
            for row in grp.itertuples(index=False)
        }

    hh21: dict[str, list[tuple]] = {}
    for k, grp in r21.groupby("audit_key", sort=False):
        hh21[str(k)] = [
            (
                int(row.membres__id),
                int(row.s01q00aa) if pd.notna(row.s01q00aa) else None,
                int(row.s01q01) if pd.notna(row.s01q01) else None,
                int(row.s01q02) if pd.notna(row.s01q02) else None,
                float(row.audit_byr) if pd.notna(row.audit_byr) else np.nan,
                float(row.audit_raw_age) if pd.notna(row.audit_raw_age) else np.nan,
            )
            for row in grp.itertuples(index=False)
        ]

    return hh18, hh21


def score_household_pair(
    members_21: list[tuple],
    members_18: dict[int, tuple],
) -> dict[str, Any]:
    """Score demographic and pre-loaded member agreement for a ``(2021-22, 2018-19)`` pair."""
    cur21 = [m for m in members_21 if m[1] != GONE]
    pre_all = [m for m in members_21 if m[1] is not None]
    pre_still = [m for m in members_21 if m[1] == STILL_MEMBER]
    pre_left = [m for m in members_21 if m[1] == GONE]

    pre_pids = {m[0] for m in pre_all}
    m18_pids = set(members_18.keys())
    pre_subset = bool(pre_pids) and pre_pids.issubset(m18_pids)
    pre_exact_set = bool(pre_pids) and (pre_pids == m18_pids)
    pre_pid_found = sum(1 for m in pre_all if m[0] in members_18)

    still_pid_found = 0
    still_sex = 0
    still_rel = 0
    still_byr_n = 0
    still_byr_exact = 0
    still_byr_1 = 0
    still_sex_byr_1 = 0
    still_age_1_5 = 0
    still_age_2_5 = 0
    still_sex_age_1_5 = 0
    still_sex_age_2_5 = 0

    for pid, _aa, sex, rel, byr, age in pre_still:
        if pid not in members_18:
            continue
        still_pid_found += 1
        s18, r18, b18, a18 = members_18[pid]
        sex_ok = sex is not None and s18 is not None and sex == s18
        if sex_ok:
            still_sex += 1
        if rel is not None and r18 is not None and rel == r18:
            still_rel += 1
        if not np.isnan(byr) and not np.isnan(b18):
            still_byr_n += 1
            if abs(byr - b18) == 0:
                still_byr_exact += 1
            if abs(byr - b18) <= 1:
                still_byr_1 += 1
                if sex_ok:
                    still_sex_byr_1 += 1
        if not np.isnan(age) and not np.isnan(a18):
            diff = age - a18
            if 1 <= diff <= 5:
                still_age_1_5 += 1
                if sex_ok:
                    still_sex_age_1_5 += 1
            if 2 <= diff <= 5:
                still_age_2_5 += 1
                if sex_ok:
                    still_sex_age_2_5 += 1

    # Unordered 1-to-1 greedy bipartite match on (sex exact & 1 <= age21 - age18 <= 5)
    # over all current 2021-22 members (works even when s01q00aa is absent or PIDs shifted).
    u18 = list(members_18.items())
    edges = []
    for i21, (pid, _aa, sex, rel, _byr, age) in enumerate(cur21):
        for j18, (pid18, (s18, r18, _b18, a18)) in enumerate(u18):
            if sex is not None and s18 is not None and sex == s18:
                if not np.isnan(age) and not np.isnan(a18):
                    diff = age - a18
                    if 1 <= diff <= 5:
                        prio = (0 if pid == pid18 else 1, abs(diff - 3.0), 0 if rel == r18 else 1)
                        edges.append((prio, i21, j18))
    edges.sort()
    used21: set[int] = set()
    used18: set[int] = set()
    unord_matches = 0
    for _prio, i21, j18 in edges:
        if i21 not in used21 and j18 not in used18:
            used21.add(i21)
            used18.add(j18)
            unord_matches += 1

    # Head-to-head comparison (s01q02 == 1)
    h21 = [m for m in cur21 if m[3] == 1]
    h18 = [v for v in members_18.values() if v[1] == 1]
    head_sex = np.nan
    head_age_1_5 = np.nan
    head_age_2_5 = np.nan
    head_sex_age_1_5 = np.nan
    head_byr_1 = np.nan
    if h21 and h18:
        _, _, s2, _, b2, a2 = h21[0]
        s1, _, b1, a1 = h18[0]
        if s2 is not None and s1 is not None:
            head_sex = float(s2 == s1)
        if not np.isnan(a2) and not np.isnan(a1):
            head_age_1_5 = float(1 <= (a2 - a1) <= 5)
            head_age_2_5 = float(2 <= (a2 - a1) <= 5)
            if not np.isnan(head_sex):
                head_sex_age_1_5 = float(bool(head_sex) and bool(head_age_1_5))
        if not np.isnan(b2) and not np.isnan(b1):
            head_byr_1 = float(abs(b2 - b1) <= 1)

    n18 = len(members_18)
    n21_cur = len(cur21)
    n_still = len(pre_still)
    return {
        "n18": n18,
        "n21_cur": n21_cur,
        "n_pre": len(pre_all),
        "n_still": n_still,
        "n_left": len(pre_left),
        "pre_pid_found": pre_pid_found,
        "pre_subset": pre_subset,
        "pre_exact_set": pre_exact_set,
        "still_pid_found": still_pid_found,
        "still_sex": still_sex,
        "still_rel": still_rel,
        "still_byr_n": still_byr_n,
        "still_byr_exact": still_byr_exact,
        "still_byr_1": still_byr_1,
        "still_sex_byr_1": still_sex_byr_1,
        "still_age_1_5": still_age_1_5,
        "still_age_2_5": still_age_2_5,
        "still_sex_age_1_5": still_sex_age_1_5,
        "still_sex_age_2_5": still_sex_age_2_5,
        "still_sex_rate": still_sex / n_still if n_still else 0.0,
        "still_rel_rate": still_rel / n_still if n_still else 0.0,
        "still_sa_rate": still_sex_age_1_5 / n_still if n_still else 0.0,
        "still_retained_frac_18": still_sex_age_1_5 / n18 if n18 else 0.0,
        "unord_matches": unord_matches,
        "unord_frac_21": unord_matches / n21_cur if n21_cur else 0.0,
        "head_sex": head_sex,
        "head_age_1_5": head_age_1_5,
        "head_age_2_5": head_age_2_5,
        "head_sex_age_1_5": head_sex_age_1_5,
        "head_byr_1": head_byr_1,
        "size_equal": bool(n21_cur == n18),
        "size_within_2": bool(abs(n21_cur - n18) <= 2),
    }


def _rate(num: float, den: float) -> float | None:
    return round(float(num) / float(den), 4) if den else None


def summarize_pair_scores(scores_df: pd.DataFrame) -> dict[str, Any]:
    """Aggregate household-level and member-level link-quality rates."""
    if scores_df.empty:
        return {"n_households": 0}
    n_pre = int(scores_df["n_pre"].sum())
    n_still = int(scores_df["n_still"].sum())
    n_left = int(scores_df["n_left"].sum())
    pre_found = int(scores_df["pre_pid_found"].sum())
    still_found = int(scores_df["still_pid_found"].sum())
    byr_n = int(scores_df["still_byr_n"].sum())
    n21 = int(scores_df["n21_cur"].sum())

    def _mean_col(col: str) -> float | None:
        s = scores_df[col].dropna()
        return round(float(s.mean()), 4) if len(s) else None

    return {
        "n_households": int(len(scores_df)),
        "n_with_preload": int((scores_df["n_pre"] > 0).sum()),
        "n_preloaded_members": n_pre,
        "n_preloaded_still": n_still,
        "n_preloaded_left": n_left,
        "pre_pid_match_rate": _rate(pre_found, n_pre),
        "still_pid_match_rate": _rate(still_found, n_still),
        "still_sex_rate": _rate(scores_df["still_sex"].sum(), still_found),
        "still_rel_rate": _rate(scores_df["still_rel"].sum(), still_found),
        "still_byr_exact_rate": _rate(scores_df["still_byr_exact"].sum(), byr_n),
        "still_byr_within_1_rate": _rate(scores_df["still_byr_1"].sum(), byr_n),
        "still_age_1_5_rate": _rate(scores_df["still_age_1_5"].sum(), still_found),
        "still_age_2_5_rate": _rate(scores_df["still_age_2_5"].sum(), still_found),
        "still_sex_age_1_5_rate": _rate(scores_df["still_sex_age_1_5"].sum(), still_found),
        "still_sex_age_2_5_rate": _rate(scores_df["still_sex_age_2_5"].sum(), still_found),
        "head_sex_rate": _mean_col("head_sex"),
        "head_age_1_5_rate": _mean_col("head_age_1_5"),
        "head_age_2_5_rate": _mean_col("head_age_2_5"),
        "head_sex_age_1_5_rate": _mean_col("head_sex_age_1_5"),
        "head_byr_within_1_rate": _mean_col("head_byr_1"),
        "size_equal_rate": _rate(scores_df["size_equal"].sum(), len(scores_df)),
        "size_within_2_rate": _rate(scores_df["size_within_2"].sum(), len(scores_df)),
        "unord_member_match_rate": _rate(scores_df["unord_matches"].sum(), n21),
    }


def classify_recurring_nonpanel(scores_df: pd.DataFrame) -> pd.DataFrame:
    """Stratify Group A (recurring ``Non panel``) households against their own 2018-19 key.

    Tiers (mutually exclusive):
    * ``high_conf_continuation``: pre-loaded PIDs subset of 2018-19 roster, at least
      one still-member sex+age ``+1..+5`` match, ``>= 50%`` of 2018-19 members
      retained with sex+age match, and head sex agrees or ``>= 2`` sex+age matches.
    * ``moderate_continuation``: pre-loaded PIDs subset of 2018-19 roster, at least
      one still-member sex+age match, and ``>= 75%`` still-member sex agreement
      (below the 50% retention bar).
    * ``all_preloaded_left``: pre-loaded roster present, every pre-loaded member
      marked gone (``s01q00aa == 2``) — same condition as the 63 excepted.
    * ``preload_pid_exceeds_own_key``: pre-loaded member numbers do not fit inside
      the own 2018-19 ``(grappe, menage)`` roster (cross-wired/swapped preload).
    * ``weak_or_uncleared_preload``: pre-loaded PIDs fit, ``n_still >= 1``, but zero
      sex+age ``+1..+5`` matches (mix of age-heaped continuations and uncleared
      pre-loaded rosters on replacement households).
    * ``no_preload_roster``: zero ``s01q00aa`` answers (control-level replacements).
    """
    out = scores_df.copy()
    tiers: list[str] = []
    age_heaped_flags: list[bool] = []
    for row in out.itertuples(index=False):
        head_sex_ok = bool(pd.notna(row.head_sex) and row.head_sex == 1.0)
        if row.n_pre == 0:
            tiers.append("no_preload_roster")
            age_heaped_flags.append(False)
        elif row.n_still == 0:
            tiers.append("all_preloaded_left")
            age_heaped_flags.append(False)
        elif not row.pre_subset:
            tiers.append("preload_pid_exceeds_own_key")
            age_heaped_flags.append(False)
        elif (
            row.still_retained_frac_18 >= 0.5
            and row.still_sex_age_1_5 >= 1
            and (head_sex_ok or row.still_sex_age_1_5 >= 2)
        ):
            tiers.append("high_conf_continuation")
            age_heaped_flags.append(False)
        elif row.still_sex_age_1_5 >= 1 and row.still_sex_rate >= 0.75:
            tiers.append("moderate_continuation")
            age_heaped_flags.append(False)
        else:
            tiers.append("weak_or_uncleared_preload")
            age_heaped_flags.append(
                bool(row.still_sex_rate == 1.0 and row.still_rel_rate == 1.0)
            )
    out["tier"] = pd.Series(tiers, index=out.index, dtype="string")
    out["age_heaped_sex_rel_match"] = pd.Series(age_heaped_flags, index=out.index, dtype=bool)
    return out


def _candidate_rank(sc: dict[str, Any]) -> tuple:
    if sc["n_still"] > 0:
        return (
            sc["still_sex_age_1_5"],
            sc["still_sex_byr_1"],
            sc["still_sex"],
            sc["still_rel"],
            int(sc["pre_exact_set"]),
            int(sc["pre_subset"]),
            sc["unord_matches"],
        )
    return (-1, -1, -1, -1, int(sc["pre_exact_set"]), int(sc["pre_subset"]), sc["unord_matches"])


def _classify_same_grappe_tier(sc: dict[str, Any]) -> str:
    if sc["n_still"] == 0:
        return "all_preloaded_left"
    if (
        sc["pre_exact_set"]
        and sc["still_sex_age_1_5"] >= 2
        and sc["still_sex_byr_1"] >= 2
        and sc["still_sa_rate"] >= 0.5
        and sc["still_sex_rate"] >= 0.9
    ):
        return "high_conf_match"
    if (
        sc["pre_subset"]
        and sc["still_sex_age_1_5"] >= 2
        and sc["still_sa_rate"] >= 0.5
        and sc["still_sex_rate"] >= 0.8
    ):
        return "probable_match"
    if sc["pre_subset"] and sc["still_sex_age_1_5"] >= 1 and sc["still_sex_rate"] >= 0.8:
        return "weak_or_single_member_match"
    return "unmatched_or_discordant"


def match_same_grappe_candidates(
    target_df: pd.DataFrame,
    cover_18: pd.DataFrame,
    hh18: dict[str, dict[int, tuple]],
    hh21: dict[str, list[tuple]],
    *,
    linked_18_keys: set[str],
    excepted_18_keys: set[str] | None = None,
    recurring_nonpanel_18_keys: set[str] | None = None,
    exclude_self: bool = False,
    control_grappe_map: dict[int, int] | None = None,
) -> pd.DataFrame:
    """Match each household in ``target_df`` to its best same-grappe 2018-19 candidate.

    Explicitly classifies both match confidence (``match_tier``) and the 2018-19
    origin household's 2021-22 status (``origin_status``) so renumbered
    continuations (``absent_in_2021``) are separated from split-offs / collisions
    with already-linked ``6,815`` households (``already_linked_6815``) and
    multi-claim collisions where two 2021-22 households claim one 2018-19 target.
    """
    excepted_18_keys = excepted_18_keys or set()
    recurring_nonpanel_18_keys = recurring_nonpanel_18_keys or set()

    c18 = cover_18.copy()
    c18["_key"] = _keys_from_frame(c18)
    c18["_grappe"] = c18["grappe"].astype(int)
    by_grappe = c18.groupby("_grappe")["_key"].apply(sorted).to_dict()
    recurs_all = linked_18_keys | excepted_18_keys | recurring_nonpanel_18_keys

    rows: list[dict[str, Any]] = []
    for row in target_df.itertuples(index=False):
        k21 = str(row.key)
        g_orig = int(row.grappe)
        g_search = control_grappe_map[g_orig] if control_grappe_map is not None else g_orig
        cands = [
            c for c in by_grappe.get(g_search, [])
            if not (exclude_self and c == k21)
        ]
        n_absent_in_grappe = sum(1 for c in cands if c not in recurs_all)
        if not cands:
            continue

        scored = []
        for c in cands:
            sc = score_household_pair(hh21.get(k21, []), hh18.get(c, {}))
            scored.append((_candidate_rank(sc), c, sc))
        scored.sort(key=lambda item: item[0], reverse=True)
        _best_rank, best_18, best_sc = scored[0]
        runner_up_sa = scored[1][2]["still_sex_age_1_5"] if len(scored) > 1 else 0

        if best_18 in linked_18_keys:
            origin_status = "already_linked_6815"
        elif best_18 in excepted_18_keys:
            origin_status = "recurs_excepted_63"
        elif best_18 in recurring_nonpanel_18_keys:
            origin_status = "recurs_nonpanel_116"
        else:
            origin_status = "absent_in_2021"

        match_tier = _classify_same_grappe_tier(best_sc)
        # Also record best match restricted to absent (unlinked) 2018-19 HHs in grappe
        absent_scored = [item for item in scored if item[1] not in recurs_all]
        best_absent_sa = absent_scored[0][2]["still_sex_age_1_5"] if absent_scored else 0

        rows.append({
            "key": k21,
            "id_2021": ID_PREFIX + k21,
            "grappe": g_orig,
            "best_18_key": best_18,
            "origin_status": origin_status,
            "match_tier": match_tier,
            "n_cands_in_grappe": len(cands),
            "n_absent_in_grappe": n_absent_in_grappe,
            "runner_up_still_sa": runner_up_sa,
            "best_absent_still_sa": best_absent_sa,
            "collides_with_linked_6815": origin_status == "already_linked_6815",
            **best_sc,
        })

    out = pd.DataFrame(rows)
    if out.empty:
        return out

    # Flag multi-claim collisions within high_conf_match and within high_conf+probable
    for col, tiers in (
        ("multi_claim_high_conf", {"high_conf_match"}),
        ("multi_claim_high_or_probable", {"high_conf_match", "probable_match"}),
    ):
        mask = out["match_tier"].isin(tiers)
        counts = out.loc[mask, "best_18_key"].value_counts()
        dup_targets = set(counts[counts > 1].index)
        out[col] = mask & out["best_18_key"].isin(dup_targets)
    return out


def check_candidate_links_single_pass(
    existing_links: dict[str, str],
    candidate_links: dict[str, str],
    baseline_ids: set[str],
    current_ids: set[str],
    *,
    prefix: str = ID_PREFIX,
) -> dict[str, Any]:
    """Check whether adding ``candidate_links`` to ``existing_links`` preserves single-pass ``id_walk`` safety.

    Distinguishes:
    * **injective / target collisions**: a candidate target already claimed by
      ``existing_links`` (e.g. a split-off from one of the 6,815 linked households)
      or claimed by two candidate households;
    * **source collisions**: a candidate 2021-22 id already present in ``existing_links``;
    * **missing baseline targets**: target not in ``baseline_ids``;
    * **single-pass hazards**: transitive chains (key is also a target) or
      rename-onto-occupied (target is held as a raw 2021-22 id in ``current_ids``);
    * **cross-key renumberings**: links where ``cur != prefix + prev`` (note that
      ``Benin/_/panel_ids.py:check_single_pass`` currently enforces same-key
      identity ``cur == PREFIX + prev`` and would need a separate rule to admit
      cross-key renumbered links).
    """
    source_overlap = sorted(set(existing_links) & set(candidate_links))
    existing_targets = set(existing_links.values())
    existing_target_collisions = sorted(
        cur for cur, prev in candidate_links.items() if prev in existing_targets
    )
    cand_target_counts: dict[str, list[str]] = {}
    for cur, prev in candidate_links.items():
        cand_target_counts.setdefault(prev, []).append(cur)
    duplicate_candidate_targets = {
        tgt: sorted(srcs) for tgt, srcs in cand_target_counts.items() if len(srcs) > 1
    }

    combined = {**existing_links, **candidate_links}
    combined_targets = set(combined.values())
    missing_baseline = sorted(t for t in combined_targets if t not in baseline_ids)
    chained = sorted(set(combined) & combined_targets)
    occupied = sorted(combined_targets & set(current_ids))
    cross_key_links = sorted(
        cur for cur, prev in candidate_links.items() if cur != prefix + prev
    )

    single_pass_safe = (
        not source_overlap
        and not existing_target_collisions
        and not duplicate_candidate_targets
        and not missing_baseline
        and not chained
        and not occupied
    )
    same_key_only = len(cross_key_links) == 0

    return {
        "n_existing": len(existing_links),
        "n_candidates": len(candidate_links),
        "single_pass_safe": single_pass_safe,
        "same_key_only": same_key_only,
        "n_source_overlap": len(source_overlap),
        "n_existing_target_collisions": len(existing_target_collisions),
        "n_duplicate_candidate_targets": len(duplicate_candidate_targets),
        "n_missing_baseline": len(missing_baseline),
        "n_chained": len(chained),
        "n_occupied": len(occupied),
        "n_cross_key_links": len(cross_key_links),
    }


def summarize_weight_availability(
    partition_df: pd.DataFrame,
    pond_21: pd.DataFrame,
    welf_21: pd.DataFrame,
) -> dict[str, Any]:
    """Audit raw weight columns (``poids`` / ``hhweight``) across the 5-way partition.

    Verifies that neither raw file ships a longitudinal ``panel_weight`` column,
    checks ``poids == hhweight`` across all households, summarizes weights by
    partition group, and quantifies within-grappe ``Non panel / Panel`` weight
    divergence (which bears directly on whether linking Non-panel households
    could safely copy ``poids`` into ``panel_weight``).
    """
    p = pond_21.copy()
    w = welf_21.copy()
    p["_key"] = _keys_from_frame(p)
    w["_key"] = _keys_from_frame(w)

    panel_weight_cols_pond = [c for c in p.columns if "panel" in c.lower()]
    panel_weight_cols_welf = [c for c in w.columns if "panel" in c.lower()]

    joined = (
        partition_df[["key", "grappe", "panel_hh", "group"]]
        .merge(p[["_key", "poids"]], left_on="key", right_on="_key", how="left", validate="one_to_one")
        .merge(w[["_key", "hhweight"]], left_on="key", right_on="_key", how="left", validate="one_to_one")
    )
    max_abs_diff = float((joined["poids"] - joined["hhweight"]).abs().max()) if len(joined) else 0.0

    by_group: dict[str, dict[str, Any]] = {}
    for grp, sub in joined.groupby("group", sort=True):
        by_group[str(grp)] = {
            "n": int(len(sub)),
            "poids_non_null": int(sub["poids"].notna().sum()),
            "hhweight_non_null": int(sub["hhweight"].notna().sum()),
            "mean_poids": round(float(sub["poids"].mean()), 2),
            "median_poids": round(float(sub["poids"].median()), 2),
        }

    # Within-grappe divergence between Panel and Non panel poids
    piv = joined.groupby(["grappe", "panel_hh"], observed=True)["poids"].first().unstack()
    if {"Panel", "Non panel"} <= set(piv.columns):
        both = piv[["Panel", "Non panel"]].dropna()
        diff = (both["Non panel"] - both["Panel"]).abs()
        ratio = both["Non panel"] / both["Panel"]
        within_grappe = {
            "n_grappes_with_both": int(len(both)),
            "n_equal_weight": int((diff < 1e-6).sum()),
            "n_different_weight": int((diff >= 1e-6).sum()),
            "median_nonpanel_to_panel_ratio": round(float(ratio.median()), 3) if len(ratio) else None,
            "p10_ratio": round(float(ratio.quantile(0.10)), 3) if len(ratio) else None,
            "p90_ratio": round(float(ratio.quantile(0.90)), 3) if len(ratio) else None,
        }
    else:
        within_grappe = {
            "n_grappes_with_both": 0,
            "n_equal_weight": 0,
            "n_different_weight": 0,
            "median_nonpanel_to_panel_ratio": None,
            "p10_ratio": None,
            "p90_ratio": None,
        }

    return {
        "raw_panel_weight_columns_in_ponderations": panel_weight_cols_pond,
        "raw_panel_weight_columns_in_welfare": panel_weight_cols_welf,
        "n_households": int(len(joined)),
        "poids_equals_hhweight_all": bool(max_abs_diff == 0.0 and joined["poids"].notna().all()),
        "max_abs_diff_poids_hhweight": max_abs_diff,
        "max_unique_poids_per_grappe_panelhh": int(
            joined.groupby(["grappe", "panel_hh"], observed=True)["poids"].nunique().max()
        ) if len(joined) else 0,
        "by_group": by_group,
        "within_grappe_panel_vs_nonpanel": within_grappe,
    }


def _control_18_key(grappe: int, key_21: str, by_grappe_18: dict[int, list[str]]) -> str | None:
    """Deterministic different 2018-19 household in the same grappe."""
    cands = [x for x in by_grappe_18.get(grappe, []) if x != key_21]
    if not cands:
        return None
    return cands[sum(ord(ch) for ch in key_21) % len(cands)]


def _score_own_and_control(
    subset_df: pd.DataFrame,
    hh18: dict[str, dict[int, tuple]],
    hh21: dict[str, list[tuple]],
    by_grappe_18: dict[int, list[str]],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    own_rows = []
    ctrl_rows = []
    for row in subset_df.itertuples(index=False):
        k = str(row.key)
        g = int(row.grappe)
        sc = score_household_pair(hh21.get(k, []), hh18.get(k, {}))
        sc["key"] = k
        sc["grappe"] = g
        sc["s00q08_replacement"] = bool(row.s00q08_replacement)
        own_rows.append(sc)
        ck = _control_18_key(g, k, by_grappe_18)
        if ck is not None:
            csc = score_household_pair(hh21.get(k, []), hh18.get(ck, {}))
            csc["key"] = k
            ctrl_rows.append(csc)
    return pd.DataFrame(own_rows), pd.DataFrame(ctrl_rows)


def audit_benin_unlinked_panel_rosters(*, benin_root: Path | None = None) -> dict[str, Any]:
    """Run the full read-only GH #1738 audit on the held Benin 2018-19 & 2021-22 files.

    Reads only via ``lsms_library.local_tools.get_dataframe`` rooted at
    ``countries_root() / 'Benin'``.  Never writes files or mutates any crosswalk.
    Returns aggregate-only counts, match rates, collision counts, and weight checks
    (zero individual household identifiers in the returned dictionary).
    """
    root = Path(benin_root) if benin_root is not None else countries_root() / "Benin"

    def _read(wave: str, fname: str, **kw: Any) -> pd.DataFrame:
        return get_dataframe(root / wave / "Data" / fname, **kw)

    cover_18 = _read(OLD_WAVE, "s00_me_ben2018.dta", convert_categoricals=True)
    cover_21 = _read(NEW_WAVE, "s00_me_ben2021.dta", convert_categoricals=True)
    roster_18 = _read(OLD_WAVE, "s01_me_ben2018.dta", convert_categoricals=False)
    roster_21 = _read(NEW_WAVE, "s01_me_ben2021.dta", convert_categoricals=False)
    pond_21 = _read(NEW_WAVE, "ehcvm_ponderations_ben2021.dta", convert_categoricals=False)
    welf_21 = _read(NEW_WAVE, "ehcvm_welfare_ben2021.dta", convert_categoricals=False)

    part = partition_2021_households(cover_18, cover_21, roster_21)
    part_counts = summarize_partition(part)
    hh18, hh21 = prepare_roster_members(cover_18, cover_21, roster_18, roster_21)

    c18_keys = _keys_from_frame(cover_18)
    c18_df = pd.DataFrame({"key": c18_keys, "grappe": cover_18["grappe"].astype(int)})
    by_grappe_18 = c18_df.groupby("grappe")["key"].apply(sorted).to_dict()

    linked_18 = set(part.loc[part["group"] == "linked", "key"])
    excepted_18 = set(part.loc[part["group"] == "panel_all_left", "key"])
    recurring_nonpanel_18 = set(part.loc[part["group"] == "nonpanel_recurring", "key"])
    existing_links = {ID_PREFIX + k: k for k in linked_18}
    baseline_ids = set(c18_keys)
    current_ids = set(part["id_2021"])

    # Cover flags per group
    cover_flags: dict[str, dict[str, int]] = {}
    for grp, sub in part.groupby("group", sort=True):
        cover_flags[str(grp)] = {
            "n": int(len(sub)),
            "has_preload": int(sub["has_preload"].sum()),
            "all_preloaded_left": int(sub["all_preloaded_left"].sum()),
            "s00q07d_oui": int(sub["s00q07d"].eq("Oui").sum()),
            "s00q07d_non": int(sub["s00q07d"].eq("Non").sum()),
            "s00q07e_oui": int(sub["s00q07e"].eq("Oui").sum()),
            "s00q07e_non": int(sub["s00q07e"].eq("Non").sum()),
            "s00q07e_na": int(sub["s00q07e"].isna().sum()),
            "s00q08_replacement": int(sub["s00q08_replacement"].sum()),
        }

    # Reference groups: 6,815 linked & 63 excepted (own key + same-grappe control)
    linked_own, linked_ctrl = _score_own_and_control(
        part[part["group"] == "linked"], hh18, hh21, by_grappe_18
    )
    exc_own, exc_ctrl = _score_own_and_control(
        part[part["group"] == "panel_all_left"], hh18, hh21, by_grappe_18
    )

    # Group A: 116 recurring Non-panel households
    grp_a_df = part[part["group"] == "nonpanel_recurring"]
    a_own, a_ctrl = _score_own_and_control(grp_a_df, hh18, hh21, by_grappe_18)
    a_strat = classify_recurring_nonpanel(a_own)
    a_tier_summary: dict[str, dict[str, Any]] = {}
    for tier, sub in a_strat.groupby("tier", sort=True):
        a_tier_summary[str(tier)] = {
            **summarize_pair_scores(sub),
            "s00q08_replacement": int(sub["s00q08_replacement"].sum()),
            "age_heaped_sex_rel_match": int(sub["age_heaped_sex_rel_match"].sum()),
        }
    # Check whether non-continuation Group A tiers strongly match a DIFFERENT same-grappe 2018-19 HH
    a_other_cands = match_same_grappe_candidates(
        grp_a_df,
        cover_18,
        hh18,
        hh21,
        linked_18_keys=linked_18,
        excepted_18_keys=excepted_18,
        recurring_nonpanel_18_keys=recurring_nonpanel_18,
        exclude_self=True,
    )
    a_other_merged = a_strat[["key", "tier"]].merge(
        a_other_cands[["key", "match_tier", "origin_status"]], on="key", how="left"
    )
    a_cross_wired = a_other_merged[
        a_other_merged["tier"].isin({"preload_pid_exceeds_own_key", "weak_or_uncleared_preload"})
        & a_other_merged["match_tier"].isin({"high_conf_match", "probable_match"})
    ]

    # Single-pass safety if high+moderate Group A continuations were linked on own key
    a_cand_links = {
        ID_PREFIX + str(k): str(k)
        for k in a_strat.loc[
            a_strat["tier"].isin({"high_conf_continuation", "moderate_continuation"}), "key"
        ]
    }
    a_single_pass = check_candidate_links_single_pass(
        existing_links, a_cand_links, baseline_ids, current_ids
    )

    # Group B: 96 new-key Non-panel households carrying pre-loaded members
    grp_b_df = part[part["group"] == "nonpanel_new_preload"]
    b_cands = match_same_grappe_candidates(
        grp_b_df,
        cover_18,
        hh18,
        hh21,
        linked_18_keys=linked_18,
        excepted_18_keys=excepted_18,
        recurring_nonpanel_18_keys=recurring_nonpanel_18,
        exclude_self=False,
    )
    sorted_grappes = sorted(by_grappe_18)
    shifted_grappe_map = {
        g: sorted_grappes[(idx + 1) % len(sorted_grappes)]
        for idx, g in enumerate(sorted_grappes)
    }
    b_ctrl = match_same_grappe_candidates(
        grp_b_df,
        cover_18,
        hh18,
        hh21,
        linked_18_keys=linked_18,
        excepted_18_keys=excepted_18,
        recurring_nonpanel_18_keys=recurring_nonpanel_18,
        exclude_self=False,
        control_grappe_map=shifted_grappe_map,
    )
    b_crosstab = {
        str(tier): {str(col): int(val) for col, val in row.items()}
        for tier, row in pd.crosstab(b_cands["match_tier"], b_cands["origin_status"]).iterrows()
    }
    b_tier_scores = {
        str(tier): summarize_pair_scores(sub)
        for tier, sub in b_cands.groupby("match_tier", sort=True)
    }
    b_high_links = {
        str(r.id_2021): str(r.best_18_key)
        for r in b_cands[b_cands["match_tier"] == "high_conf_match"].itertuples(index=False)
    }
    b_high_single_pass = check_candidate_links_single_pass(
        existing_links, b_high_links, baseline_ids, current_ids
    )
    b_high_prob_links = {
        str(r.id_2021): str(r.best_18_key)
        for r in b_cands[
            b_cands["match_tier"].isin({"high_conf_match", "probable_match"})
        ].itertuples(index=False)
    }
    b_high_prob_single_pass = check_candidate_links_single_pass(
        existing_links, b_high_prob_links, baseline_ids, current_ids
    )

    # Group C: 11 PanelHH = Panel with no 2018-19 key
    grp_c_df = part[part["group"] == "panel_no_key"]
    c_cands = match_same_grappe_candidates(
        grp_c_df,
        cover_18,
        hh18,
        hh21,
        linked_18_keys=linked_18,
        excepted_18_keys=excepted_18,
        recurring_nonpanel_18_keys=recurring_nonpanel_18,
        exclude_self=False,
    )
    c_summary = {
        "n_households": int(len(c_cands)),
        "n_preloaded_members": int(c_cands["n_pre"].sum()),
        "n_preloaded_still": int(c_cands["n_still"].sum()),
        "n_preloaded_left": int(c_cands["n_left"].sum()),
        "n_all_preloaded_left": int((c_cands["n_still"] == 0).sum()),
        "n_s00q07d_non": int(grp_c_df["s00q07d"].eq("Non").sum()),
        "n_s00q07e_oui": int(grp_c_df["s00q07e"].eq("Oui").sum()),
        "n_in_grappes_with_zero_absent_2018": int((c_cands["n_absent_in_grappe"] == 0).sum()),
        "n_with_any_absent_2018_sex_age_match": int((c_cands["best_absent_still_sa"] > 0).sum()),
        "n_best_match_already_linked_6815": int(c_cands["collides_with_linked_6815"].sum()),
        "n_multi_member_sex_age_collision_with_6815": int(
            (c_cands["collides_with_linked_6815"] & (c_cands["still_sex_age_1_5"] >= 2)).sum()
        ),
        "origin_status_counts": {
            str(k): int(v) for k, v in c_cands["origin_status"].value_counts().items()
        },
        "match_tier_counts": {
            str(k): int(v) for k, v in c_cands["match_tier"].value_counts().items()
        },
    }

    weights = summarize_weight_availability(part, pond_21, welf_21)

    return {
        "partition": part_counts,
        "cover_flags_by_group": cover_flags,
        "benchmarks": {
            "linked_6815": summarize_pair_scores(linked_own),
            "linked_6815_control": summarize_pair_scores(linked_ctrl),
            "excepted_63": summarize_pair_scores(exc_own),
            "excepted_63_control": summarize_pair_scores(exc_ctrl),
        },
        "group_a_recurring_nonpanel": {
            "overall": summarize_pair_scores(a_own),
            "control": summarize_pair_scores(a_ctrl),
            "with_preload": summarize_pair_scores(a_own[a_own["n_pre"] > 0]),
            "without_preload": summarize_pair_scores(a_own[a_own["n_pre"] == 0]),
            "tiers": a_tier_summary,
            "n_cross_wired_matching_other_same_grappe": int(len(a_cross_wired)),
            "cross_wired_origin_status": {
                str(k): int(v) for k, v in a_cross_wired["origin_status"].value_counts().items()
            },
            "single_pass_check_high_and_moderate": a_single_pass,
        },
        "group_b_new_key_preload": {
            "overall_best_same_grappe": summarize_pair_scores(b_cands),
            "crosstab_tier_x_origin": b_crosstab,
            "tier_scores": b_tier_scores,
            "wrong_grappe_control_tier_counts": {
                str(k): int(v) for k, v in b_ctrl["match_tier"].value_counts().items()
            },
            "n_multi_claim_high_conf_rows": int(b_cands["multi_claim_high_conf"].sum()),
            "n_multi_claim_high_or_probable_rows": int(b_cands["multi_claim_high_or_probable"].sum()),
            "single_pass_check_high_conf": b_high_single_pass,
            "single_pass_check_high_and_probable": b_high_prob_single_pass,
        },
        "group_c_panel_no_key": c_summary,
        "weights": weights,
    }
