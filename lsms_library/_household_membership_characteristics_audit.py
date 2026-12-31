"""Read-only diagnostic audit for GH #2215: ``household_characteristics``
residence vs. explicit membership vs. blank-age filtering.

Pure diagnostic module, NOT imported by any runtime table builder or framework
module, so no build fingerprint folds it in.

All held-data reads use sanctioned LSMS Library IO (``Country``,
``get_dataframe``, ``countries_root``); the cross-country roster schema
inventory is strictly source-free (reads config/scripts and
``Wave.sources.uses()`` only, never raw ``.dta`` blobs).  Returned summaries
contain aggregate counts only and never expose real household identifiers.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any, Iterable, Mapping
import warnings

import numpy as np
import pandas as pd
import yaml

from lsms_library._pooled import refuse_pooled
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import (
    _is_int_bound,
    age_intervals,
    dummies,
    format_id,
    format_interval,
    roster_to_characteristics,
)

#: All eight Uganda UNPS waves (UNHS 2005/06 baseline + Waves 1-5, 7-8).
UGANDA_WAVES: tuple[str, ...] = (
    "2005-06",
    "2009-10",
    "2010-11",
    "2011-12",
    "2013-14",
    "2015-16",
    "2018-19",
    "2019-20",
)

#: ``h2q7`` codes representing current usual or regular household members
#: (2009-10 through 2019-20; matches Section 2 Col 3 codes 1-4 in 2005-06).
UGANDA_CURRENT_MEMBER_CODES: frozenset[int] = frozenset({1, 2, 3, 4})

#: ``h2q7`` codes explicitly marking non-members:
#: 5 = Guest, 6 = Usual member left >6 months ago, 7 = Left permanently,
#: 10 = Deceased (used in 2010-11 and 2015-16).
UGANDA_EXPLICIT_NONMEMBER_CODES: frozenset[int] = frozenset({5, 6, 7, 10})

#: ``h2q6`` (reason for staying less than 12 months, 2009-10 onward) code for a
#: death.  In 2018-19 every such row has ``h2q7`` missing; the audit counts the
#: two fields jointly (``h2q6_deceased_*`` in ``reconciliation``).
UGANDA_H2Q6_DECEASED_CODE: int = 10

#: 2005-06 ``mbr2vst`` code for still-member at Visit 2 (codes 2 and 3 left
#: between visits).
UGANDA_2005_STILL_MEMBER_CODE: int = 1

_NA_STRINGS = frozenset({"<NA>", "None", "nan", ""})


class _PermissiveYamlLoader(yaml.SafeLoader):
    """YAML loader that ignores custom tags such as ``!make`` for static audits."""


_PermissiveYamlLoader.add_multi_constructor(
    "!", lambda _loader, _suffix, _node: None
)


def _load_yaml_static(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    loaded = yaml.load(path.read_text(encoding="utf-8"), Loader=_PermissiveYamlLoader)
    return loaded if isinstance(loaded, dict) else {}


@dataclass(frozen=True)
class WaveStatusRow:
    """Per-(wave, residential status) cross-tabulation counts."""

    wave: str
    status_code: int | None
    status_label: str
    total_rows: int
    ms_zero: int
    ms_1_to_11: int
    ms_12: int
    ms_gt_12: int
    ms_na: int
    served_age_present: int
    served_age_na: int
    raw_age_na: int
    served_sex_na: int
    pass_res_served: int
    admitted_today: int
    pass_res_served_age_na: int
    pass_res_raw_age_na: int
    pass_res_sex_na: int


@dataclass(frozen=True)
class CounterfactualDelta:
    """Household- and person-level delta between served and counterfactual rules.

    ``households_changed`` counts households whose SIZE differs.  A household that
    loses one person and gains another is not in it; ``moved_out`` / ``moved_in``
    count those people.  The two means are taken over different sets of households
    and mix exits with newly counted unknown ages, so their difference compares
    two rules and is not the effect of the exits alone.
    """

    wave: str
    rule_name: str
    base_households: int
    cf_households: int
    households_dropped: int
    households_added: int
    households_changed: int
    households_shrank: int
    households_grew: int
    base_persons: int
    cf_persons: int
    moved_out: int
    moved_in: int
    net_persons: int
    base_mean_hsize: float
    cf_mean_hsize: float
    base_mean_log_hsize: float
    cf_mean_log_hsize: float


@dataclass(frozen=True)
class UgandaWaveAudit:
    """Complete diagnostic summary for one Uganda wave."""

    wave: str
    raw_rows: int
    served_roster_rows: int
    served_hc_households: int
    served_hc_persons: int
    status_rows: tuple[WaveStatusRow, ...]
    counterfactuals: Mapping[str, CounterfactualDelta]
    reconciliation: Mapping[str, int]


@dataclass(frozen=True)
class CountryWaveRosterSchema:
    """Source-free static classification of one country/wave ``household_roster``."""

    country: str
    wave: str
    config_kind: str
    serves_departed: bool
    residence_columns: tuple[str, ...]
    has_residence_missing_code_rule: bool
    category: str
    upstream_filter_notes: tuple[str, ...]


def _resolve_residence_mask(
    roster_df: pd.DataFrame,
) -> tuple[np.ndarray, bool]:
    """Replicate ``roster_to_characteristics`` residence duration filter exactly.

    Expects lower-cased column names.  Returns ``(keep_mask, has_residence_cols)``.
    """
    def _numeric(col: str) -> np.ndarray:
        return pd.to_numeric(roster_df[col], errors="coerce").astype("float64").to_numpy()

    sources: list[np.ndarray] = []
    if "monthsspent" in roster_df.columns:
        sources.append(_numeric("monthsspent"))
    if "monthsaway" in roster_df.columns:
        sources.append(np.clip(12.0 - _numeric("monthsaway"), 0.0, None))
    if "weeksaway" in roster_df.columns:
        sources.append(np.clip(12.0 - (_numeric("weeksaway") / (52.0 / 12.0)), 0.0, None))

    if not sources:
        return np.ones(len(roster_df), dtype=bool), False

    ms = sources[0]
    for alt in sources[1:]:
        ms = np.where(np.isnan(ms), alt, ms)

    age = _numeric("age") if "age" in roster_df.columns else np.full(len(roster_df), np.nan)
    if "residencemissingcode" in roster_df.columns:
        coded = (
            roster_df["residencemissingcode"]
            .astype("boolean")
            .fillna(False)
            .to_numpy(dtype=bool)
        )
    else:
        coded = np.zeros(len(roster_df), dtype=bool)

    with np.errstate(invalid="ignore"):
        keep = (~np.isnan(ms) & ((ms > 0) | (age < 1))) | (coded & np.isnan(ms))

    has_ms = ~np.isnan(ms) | coded
    idx_names = roster_df.index.names or []
    if "t" in idx_names:
        t_vals = pd.Index(roster_df.index.get_level_values("t"))
        wave_has_ms = (
            pd.Series(has_ms)
            .groupby(t_vals, dropna=False)
            .transform("any")
            .to_numpy()
        )
    else:
        wave_has_ms = np.full(len(roster_df), bool(has_ms.any()))

    return (keep | ~wave_has_ms), True


def counterfactual_roster_characteristics(
    df: pd.DataFrame,
    *,
    membership_col: str | None = None,
    current_member_values: Iterable[Any] | None = None,
    excluded_member_values: Iterable[Any] | None = None,
    departed_col: str = "Departed",
    exclude_departed: bool = True,
    apply_residence_filter: bool = True,
    count_age_unknown_members: bool = True,
    count_sex_unknown_members: bool = False,
    age_cuts: tuple[float, ...] = (4, 9, 14, 19, 31, 51),
    drop: str = "pid",
    final_index: Iterable[str] = ("t", "v", "i"),
    mover_sentinel: str | None = "Mover",
) -> pd.DataFrame:
    """Diagnostic prototype of explicit membership filtering + age-unknown HSize.

    Does NOT alter :func:`lsms_library.transformations.roster_to_characteristics`.
    Rules applied in order:
    1. If ``exclude_departed`` and ``departed_col`` is present, rows where
       ``Departed == True`` are excluded *even if* ``MonthsSpent > 0`` or the
       wave has no residence column.
    2. If ``membership_col`` is provided:
       - when ``current_member_values`` is set, only rows with values in that
         set are kept (NA excluded);
       - when ``excluded_member_values`` is set, rows in that set are excluded
         (NA kept unless also excluded via ``current_member_values``).
    3. If ``apply_residence_filter`` is True, applies the exact current
       ``roster_to_characteristics`` residence-duration filter (with infant
       ``Age < 1`` exception, ``ResidenceMissingCode``, and per-wave fallback).
    4. Age-sex bracket columns count members with both non-null ``Sex`` and
       non-null ``Age`` (matching ``roster_to_characteristics``).
    5. ``log HSize`` counts all kept members eligible for household size:
       always includes members with known ``Sex`` and ``Age``, plus members
       with unknown ``Age`` when ``count_age_unknown_members=True`` (and
       unknown ``Sex`` when ``count_sex_unknown_members=True``).  Households
       whose only kept members lack age survive with ``0`` in every bracket and
       a positive ``HSize`` reflected in ``log HSize``.

    A frame of several countries is refused: households of two countries can
    share an ``i``.
    """
    refuse_pooled(
        df, "counterfactual_roster_characteristics",
        "households of two countries can share an i",
    )
    final_index_list = list(final_index)
    roster_df = df.copy()
    roster_df.columns = roster_df.columns.str.lower()

    for col in ("sex", "age"):
        if col in roster_df.columns:
            roster_df[col] = roster_df[col].replace({s: pd.NA for s in _NA_STRINGS})

    keep = np.ones(len(roster_df), dtype=bool)

    dep_lower = departed_col.lower()
    if exclude_departed and dep_lower in roster_df.columns:
        is_dep = (
            roster_df[dep_lower]
            .astype("boolean")
            .fillna(False)
            .to_numpy(dtype=bool)
        )
        keep &= ~is_dep

    if membership_col is not None:
        mcol = membership_col.lower()
        if mcol not in roster_df.columns:
            raise KeyError(f"membership_col {membership_col!r} not in roster columns")
        series = roster_df[mcol]
        if current_member_values is not None:
            allowed = set(current_member_values)
            keep &= series.isin(allowed).fillna(False).to_numpy(dtype=bool)
        if excluded_member_values is not None:
            disallowed = set(excluded_member_values)
            keep &= ~series.isin(disallowed).fillna(False).to_numpy(dtype=bool)

    if apply_residence_filter:
        res_keep, _ = _resolve_residence_mask(roster_df)
        keep &= res_keep

    members = roster_df.loc[keep].copy()

    # Apply mover sentinel on final_index levels (same contract as roster_to_characteristics)
    if drop in (members.index.names or []):
        members.index = members.index.droplevel(drop)
    idx_df = members.index.to_frame(index=False)
    if mover_sentinel is not None:
        for level in final_index_list:
            if level in idx_df.columns and idx_df[level].isna().any():
                idx_df[level] = idx_df[level].fillna(mover_sentinel)
        members.index = pd.MultiIndex.from_frame(idx_df)

    sex_ok = members["sex"].notna().to_numpy(dtype=bool)
    age_num = pd.to_numeric(members["age"], errors="coerce")
    age_ok = age_num.notna().to_numpy(dtype=bool)

    in_hsize = (sex_ok | count_sex_unknown_members) & (age_ok | count_age_unknown_members)
    in_brackets = sex_ok & age_ok

    size_rows = members.loc[in_hsize]
    if size_rows.empty:
        empty_idx = pd.MultiIndex.from_arrays(
            [[] for _ in final_index_list], names=final_index_list
        )
        return pd.DataFrame({"log HSize": pd.Series(dtype="float64")}, index=empty_idx)

    hsize = (
        pd.Series(1, index=size_rows.index, dtype="int64")
        .groupby(level=final_index_list)
        .sum()
    )

    bracket_rows = members.loc[in_brackets].copy()
    if bracket_rows.empty:
        out = pd.DataFrame(index=hsize.index)
        out["log HSize"] = np.log(hsize.astype("float64"))
        return out

    bracket_rows["age_interval"] = age_intervals(
        pd.to_numeric(bracket_rows["age"], errors="coerce"), age_cuts
    )
    compact = all(_is_int_bound(c) for c in age_cuts if c != 0)
    bracket_rows["sex_age"] = bracket_rows.apply(
        lambda x: (
            f"{x['sex']} {format_interval(x['age_interval'], compact=compact)}"
            if not pd.isna(x["age_interval"])
            else f"{x['sex']} NA"
        ),
        axis=1,
    )
    dum = dummies(bracket_rows, ["sex_age"])
    dum.columns = dum.columns.get_level_values(0)
    brackets = dum.groupby(level=final_index_list).sum()
    brackets = brackets.reindex(hsize.index, fill_value=0).astype("int64")
    brackets["log HSize"] = np.log(hsize.astype("float64"))
    return brackets


def compute_counterfactual_delta(
    wave: str,
    rule_name: str,
    hh_keys: pd.MultiIndex,
    base_mask: np.ndarray,
    cf_mask: np.ndarray,
) -> CounterfactualDelta:
    """Compute exact household- and person-level movement between two boolean masks."""
    base_hh = pd.Series(base_mask.astype("int64"), index=hh_keys).groupby(
        level=list(hh_keys.names)
    ).sum()
    base_hh = base_hh[base_hh > 0]

    cf_hh = pd.Series(cf_mask.astype("int64"), index=hh_keys).groupby(
        level=list(hh_keys.names)
    ).sum()
    cf_hh = cf_hh[cf_hh > 0]

    all_hhs = base_hh.index.union(cf_hh.index)
    b = base_hh.reindex(all_hhs, fill_value=0)
    c = cf_hh.reindex(all_hhs, fill_value=0)
    diff = c - b

    return CounterfactualDelta(
        wave=wave,
        rule_name=rule_name,
        base_households=int(len(base_hh)),
        cf_households=int(len(cf_hh)),
        households_dropped=int(((b > 0) & (c == 0)).sum()),
        households_added=int(((b == 0) & (c > 0)).sum()),
        households_changed=int((diff != 0).sum()),
        households_shrank=int((diff < 0).sum()),
        households_grew=int((diff > 0).sum()),
        base_persons=int(base_hh.sum()),
        cf_persons=int(cf_hh.sum()),
        moved_out=int((base_mask & ~cf_mask).sum()),
        moved_in=int((~base_mask & cf_mask).sum()),
        net_persons=int(cf_hh.sum() - base_hh.sum()),
        base_mean_hsize=float(base_hh.mean()) if len(base_hh) else float("nan"),
        cf_mean_hsize=float(cf_hh.mean()) if len(cf_hh) else float("nan"),
        base_mean_log_hsize=(
            float(np.log(base_hh.astype("float64")).mean()) if len(base_hh) else float("nan")
        ),
        cf_mean_log_hsize=(
            float(np.log(cf_hh.astype("float64")).mean()) if len(cf_hh) else float("nan")
        ),
    )


def audit_uganda_wave_frames(
    wave: str,
    raw_df: pd.DataFrame,
    cat_df: pd.DataFrame,
    served_wave_roster: pd.DataFrame,
    *,
    served_wave_hc: pd.DataFrame | None = None,
    updated_ids_for_wave: Mapping[str, str] | None = None,
) -> UgandaWaveAudit:
    """Audit one Uganda wave given raw GSEC2 frames and served roster/characteristics.

    Pure frame-level helper so both synthetic tests and held-data tests share
    one single code path.
    """
    src = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    wmap = updated_ids_for_wave or {}

    r_hh = raw_df[src["r_hhid"]].map(format_id)
    r_pid = raw_df[src["r_pid"]].map(format_id)
    walked_i = r_hh.map(lambda x: wmap.get(x, x))
    raw_keys = pd.MultiIndex.from_arrays(
        [walked_i.to_numpy(), r_pid.to_numpy()], names=["i", "pid"]
    )
    if raw_keys.duplicated().any():
        raise ValueError(f"Uganda {wave}: duplicate (walked_i, pid) keys in GSEC2")

    # The labelled read is a second read of the file: line it up by person.
    c_hh = cat_df[src["r_hhid"]].map(format_id)
    cat_keys = pd.MultiIndex.from_arrays(
        [
            c_hh.map(lambda x: wmap.get(x, x)).to_numpy(),
            cat_df[src["r_pid"]].map(format_id).to_numpy(),
        ],
        names=["i", "pid"],
    )
    cat_pos = cat_keys.get_indexer(raw_keys) if cat_keys.is_unique else None
    if cat_pos is None or len(cat_keys) != len(raw_keys) or (cat_pos < 0).any():
        raise ValueError(
            f"Uganda {wave}: the labelled read does not hold the same people as the coded read"
        )
    cat_df = cat_df.iloc[cat_pos]

    sr = served_wave_roster.reset_index()
    sr_keys = pd.MultiIndex.from_arrays(
        [sr["i"].map(format_id).to_numpy(), sr["pid"].map(format_id).to_numpy()],
        names=["i", "pid"],
    )
    if not sr_keys.isin(raw_keys).all():
        raise ValueError(f"Uganda {wave}: served roster keys not a subset of GSEC2")

    sr_idx = sr.set_index(sr_keys)
    aligned_age = pd.to_numeric(sr_idx["Age"].reindex(raw_keys), errors="coerce").to_numpy()
    aligned_ms = pd.to_numeric(
        sr_idx["MonthsSpent"].reindex(raw_keys), errors="coerce"
    ).to_numpy()
    aligned_sex_ok = sr_idx["Sex"].reindex(raw_keys).notna().to_numpy(dtype=bool)
    in_served = raw_keys.isin(sr_keys)

    raw_age = pd.to_numeric(raw_df[src["age"]], errors="coerce").to_numpy()
    raw_ms_col = "h2q6" if wave == "2005-06" else "h2q5"
    raw_ms = pd.to_numeric(raw_df[raw_ms_col], errors="coerce").to_numpy()

    with np.errstate(invalid="ignore"):
        pass_res_served = (
            in_served & (~np.isnan(aligned_ms)) & ((aligned_ms > 0) | (aligned_age < 1))
        )
        pass_res_raw = (~np.isnan(raw_ms)) & ((raw_ms > 0) | (raw_age < 1))
    admitted_today = pass_res_served & (~np.isnan(aligned_age)) & aligned_sex_ok

    if wave == "2005-06":
        code_arr = pd.to_numeric(raw_df["mbr2vst"], errors="coerce")
        label_arr = cat_df["mbr2vst"].astype("string").fillna("NA")
    else:
        code_arr = pd.to_numeric(raw_df["h2q7"], errors="coerce")
        label_arr = cat_df["h2q7"].astype("string").fillna("NA")

    # Build deterministic status rows
    status_pairs = pd.DataFrame(
        {
            "code": code_arr.to_numpy(),
            "label": label_arr.to_numpy(),
            "ms": aligned_ms,
            "age_ok": ~np.isnan(aligned_age),
            "raw_age_ok": ~np.isnan(raw_age),
            "sex_ok": aligned_sex_ok,
            "in_served": in_served,
            "pass_res": pass_res_served,
            "pass_res_raw": pass_res_raw,
            "admitted": admitted_today,
        }
    )
    status_pairs["label"] = status_pairs["label"].astype(str)

    status_rows: list[WaveStatusRow] = []
    # dropna=False: a missing status is a group of its own, and it sorts last.
    for (code, lbl), sub in status_pairs.groupby(["code", "label"], dropna=False, sort=True):
        ck = None if pd.isna(code) else int(code)
        ms = sub["ms"].to_numpy()
        age_ok = sub["age_ok"].to_numpy(dtype=bool)
        raw_age_ok = sub["raw_age_ok"].to_numpy(dtype=bool)
        sex_ok = sub["sex_ok"].to_numpy(dtype=bool)
        pres = sub["pass_res"].to_numpy(dtype=bool)
        pres_raw = sub["pass_res_raw"].to_numpy(dtype=bool)
        adm = sub["admitted"].to_numpy(dtype=bool)
        with np.errstate(invalid="ignore"):
            ms_zero = int((ms == 0).sum())
            ms_1_11 = int(((ms > 0) & (ms < 12)).sum())
            ms_12 = int((ms == 12).sum())
            ms_gt12 = int((ms > 12).sum())
            ms_na = int(np.isnan(ms).sum())
        status_rows.append(
            WaveStatusRow(
                wave=wave,
                status_code=ck,
                status_label=lbl,
                total_rows=int(len(sub)),
                ms_zero=ms_zero,
                ms_1_to_11=ms_1_11,
                ms_12=ms_12,
                ms_gt_12=ms_gt12,
                ms_na=ms_na,
                served_age_present=int(age_ok.sum()),
                served_age_na=int((~age_ok).sum()),
                raw_age_na=int((~raw_age_ok).sum()),
                served_sex_na=int((~sex_ok).sum()),
                pass_res_served=int(pres.sum()),
                admitted_today=int(adm.sum()),
                pass_res_served_age_na=int((pres & ~age_ok).sum()),
                pass_res_raw_age_na=int((pres_raw & ~raw_age_ok).sum()),
                pass_res_sex_na=int((pres & ~sex_ok).sum()),
            )
        )
    for field, whole in (
        ("total_rows", len(raw_df)),
        ("ms_na", int(np.isnan(aligned_ms).sum())),
        ("pass_res_served", int(pass_res_served.sum())),
        ("admitted_today", int(admitted_today.sum())),
    ):
        if sum(getattr(r, field) for r in status_rows) != whole:
            raise AssertionError(f"Uganda {wave}: status rows do not add up to {field}={whole}")

    # Now compute counterfactual deltas on served_wave_roster rows (with canonical (v, i))
    raw_status_series = pd.Series(code_arr.to_numpy(), index=raw_keys)
    sr_status = raw_status_series.reindex(sr_keys).to_numpy()
    sr_age = pd.to_numeric(sr["Age"], errors="coerce").to_numpy()
    sr_ms = pd.to_numeric(sr["MonthsSpent"], errors="coerce").to_numpy()
    sr_sex_ok = sr["Sex"].notna().to_numpy(dtype=bool)
    sr_age_ok = ~np.isnan(sr_age)

    with np.errstate(invalid="ignore"):
        sr_pass_res = (~np.isnan(sr_ms)) & ((sr_ms > 0) | (sr_age < 1))
    sr_base = sr_pass_res & sr_age_ok & sr_sex_ok

    v_col = (
        sr["v"].fillna("Mover").astype(str).to_numpy()
        if "v" in sr.columns
        else np.full(len(sr), "Mover")
    )
    hh_keys = pd.MultiIndex.from_arrays([v_col, sr["i"].to_numpy()], names=["v", "i"])

    counterfactuals: dict[str, CounterfactualDelta] = {}
    if wave == "2005-06":
        cf_v1 = sr_pass_res & sr_sex_ok
        cf_v2 = sr_pass_res & (sr_status == UGANDA_2005_STILL_MEMBER_CODE) & sr_sex_ok
        counterfactuals["v1_baseline_plus_age_unknown"] = compute_counterfactual_delta(
            wave, "v1_baseline_plus_age_unknown", hh_keys, sr_base, cf_v1
        )
        counterfactuals["v2_still_member_plus_ms"] = compute_counterfactual_delta(
            wave, "v2_still_member_plus_ms", hh_keys, sr_base, cf_v2
        )
    else:
        st_s = pd.Series(sr_status)
        is_member_14 = st_s.isin(UGANDA_CURRENT_MEMBER_CODES).to_numpy(dtype=bool)
        is_nonmember = st_s.isin(UGANDA_EXPLICIT_NONMEMBER_CODES).to_numpy(dtype=bool)

        # Primary counterfactual: explicit h2q7 in 1..4 + existing MonthsSpent filter +
        # count age-unknown current members in HSize (sex-known required as today).
        cf_strict_ms = sr_pass_res & is_member_14 & sr_sex_ok
        # Alternative 1: drop only explicit non-members (5, 6, 7, 10) + MonthsSpent +
        # count age-unknown members (retains NA/0 status rows that pass MonthsSpent).
        cf_excl_nonmem_ms = sr_pass_res & (~is_nonmember) & sr_sex_ok
        # Alternative 2: explicit h2q7 in 1..4 alone (replacing MonthsSpent filter) +
        # count age-unknown current members (sex-known required).
        cf_h2q7_only = is_member_14 & sr_sex_ok

        counterfactuals["strict_member_1_to_4_plus_ms"] = compute_counterfactual_delta(
            wave, "strict_member_1_to_4_plus_ms", hh_keys, sr_base, cf_strict_ms
        )
        counterfactuals["exclude_explicit_nonmembers_plus_ms"] = compute_counterfactual_delta(
            wave, "exclude_explicit_nonmembers_plus_ms", hh_keys, sr_base, cf_excl_nonmem_ms
        )
        counterfactuals["strict_member_1_to_4_no_ms"] = compute_counterfactual_delta(
            wave, "strict_member_1_to_4_no_ms", hh_keys, sr_base, cf_h2q7_only
        )

    # Reconciliation counters (exact counts for GH #2215 & #2068 U14 verification)
    with np.errstate(invalid="ignore"):
        raw_age_na_ms_pos = int((np.isnan(raw_age) & (raw_ms > 0)).sum())
        raw_age_na_ms_1_11 = int((np.isnan(raw_age) & (raw_ms > 0) & (raw_ms < 12)).sum())
        served_age_na_pass_res = int((pass_res_served & np.isnan(aligned_age)).sum())
        infants_zero_ms_kept = int((in_served & (aligned_ms == 0) & (aligned_age < 1)).sum())
    reconciliation: dict[str, int] = {
        "raw_age_na_total": int(np.isnan(raw_age).sum()),
        "raw_age_na_ms_gt_0": raw_age_na_ms_pos,
        "raw_age_na_ms_1_to_11": raw_age_na_ms_1_11,
        "served_age_na_pass_res": served_age_na_pass_res,
        "infants_zero_ms_kept": infants_zero_ms_kept,
        "status_missing": int(code_arr.isna().sum()),
    }
    if wave != "2005-06" and "h2q6" in raw_df.columns:
        is_dead = (
            pd.to_numeric(raw_df["h2q6"], errors="coerce")
            .eq(UGANDA_H2Q6_DECEASED_CODE)
            .to_numpy(dtype=bool)
        )
        no_status = code_arr.isna().to_numpy(dtype=bool)
        with np.errstate(invalid="ignore"):
            reconciliation.update(
                {
                    "h2q6_deceased": int(is_dead.sum()),
                    "h2q6_deceased_status_missing": int((is_dead & no_status).sum()),
                    "h2q6_deceased_status_missing_ms_gt_0": int(
                        (is_dead & no_status & (raw_ms > 0)).sum()
                    ),
                    "status_missing_ms_gt_0": int((no_status & (raw_ms > 0)).sum()),
                }
            )
    if wave != "2005-06":
        is_left_perm = code_arr.eq(7).to_numpy(dtype=bool)
        is_guest = code_arr.eq(5).to_numpy(dtype=bool)
        is_left_6m = code_arr.eq(6).to_numpy(dtype=bool)
        is_deceased = code_arr.eq(10).to_numpy(dtype=bool)
        is_nonmem_all = is_left_perm | is_guest | is_left_6m | is_deceased
        with np.errstate(invalid="ignore"):
            reconciliation.update(
                {
                    "left_perm_total": int(is_left_perm.sum()),
                    "left_perm_raw_age_present": int((is_left_perm & ~np.isnan(raw_age)).sum()),
                    "left_perm_served_age_present": int(
                        (is_left_perm & ~np.isnan(aligned_age)).sum()
                    ),
                    "left_perm_raw_age_present_served_age_present": int(
                        (is_left_perm & ~np.isnan(raw_age) & ~np.isnan(aligned_age)).sum()
                    ),
                    # Stated age blank, served age present.  Where the served age
                    # came from is not tested here.
                    "left_perm_raw_age_na_served_age_present": int(
                        (is_left_perm & np.isnan(raw_age) & ~np.isnan(aligned_age)).sum()
                    ),
                    "left_perm_admitted_today": int((is_left_perm & admitted_today).sum()),
                    "left_perm_raw_age_na_ms_gt_0": int(
                        (is_left_perm & np.isnan(raw_age) & (raw_ms > 0)).sum()
                    ),
                    "guest_admitted_today": int((is_guest & admitted_today).sum()),
                    "guest_raw_age_na_ms_gt_0": int(
                        (is_guest & np.isnan(raw_age) & (raw_ms > 0)).sum()
                    ),
                    "left_6m_admitted_today": int((is_left_6m & admitted_today).sum()),
                    "left_6m_raw_age_na_ms_gt_0": int(
                        (is_left_6m & np.isnan(raw_age) & (raw_ms > 0)).sum()
                    ),
                    "deceased_admitted_today": int((is_deceased & admitted_today).sum()),
                    "explicit_nonmembers_admitted_today": int(
                        (is_nonmem_all & admitted_today).sum()
                    ),
                    "current_members_pass_res_served_age_na": int(
                        (
                            code_arr.isin(UGANDA_CURRENT_MEMBER_CODES).to_numpy(dtype=bool)
                            & pass_res_served
                            & np.isnan(aligned_age)
                        ).sum()
                    ),
                }
            )
    else:
        is_v2_left = code_arr.isin([2, 3]).to_numpy(dtype=bool)
        reconciliation.update(
            {
                "v2_left_total": int(is_v2_left.sum()),
                "v2_left_admitted_today": int((is_v2_left & admitted_today).sum()),
                # The visit-1 status (h2q3) is not released; "current" here is
                # still a member at visit 2.
                "current_members_pass_res_served_age_na": int(
                    (
                        code_arr.eq(UGANDA_2005_STILL_MEMBER_CODE).to_numpy(dtype=bool)
                        & pass_res_served
                        & np.isnan(aligned_age)
                    ).sum()
                ),
            }
        )

    # Verify agreement with served household_characteristics, household by household
    base_size = (
        pd.Series(sr_base.astype("int64"), index=hh_keys)
        .groupby(level=list(hh_keys.names))
        .sum()
    )
    base_size = base_size[base_size > 0]
    hc_hh_count = int(len(base_size))
    hc_person_count = int(sr_base.sum())
    if served_wave_hc is not None:
        served_size = np.exp(served_wave_hc["log HSize"].astype("float64")).round().astype("int64")
        served_size.index = pd.MultiIndex.from_arrays(
            [
                served_size.index.get_level_values("v").astype(str),
                served_size.index.get_level_values("i"),
            ],
            names=["v", "i"],
        )
        off = int(base_size.sub(served_size, fill_value=0).ne(0).sum())
        if off or not served_size.index.is_unique:
            raise AssertionError(
                f"Uganda {wave}: baseline mismatch against served household_characteristics "
                f"in {off} households"
            )

    return UgandaWaveAudit(
        wave=wave,
        raw_rows=int(len(raw_df)),
        served_roster_rows=int(len(sr)),
        served_hc_households=hc_hh_count,
        served_hc_persons=hc_person_count,
        status_rows=tuple(status_rows),
        counterfactuals=counterfactuals,
        reconciliation=reconciliation,
    )


def audit_uganda_all_waves(
    country: Any | None = None,
) -> dict[str, UgandaWaveAudit]:
    """Run the complete 8-wave Uganda empirical census using sanctioned IO."""
    import lsms_library as ll

    uga = country if country is not None else ll.Country("Uganda")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        served_roster = uga.household_roster()
        served_hc = uga.household_characteristics()
    updated_ids = uga.updated_ids

    results: dict[str, UgandaWaveAudit] = {}
    ug_root = countries_root() / "Uganda"
    for w in UGANDA_WAVES:
        path = str(ug_root / w / "Data" / ug.GSEC2_FILES[w])
        raw_df = get_dataframe(path, convert_categoricals=False)
        cat_df = get_dataframe(path, convert_categoricals=True)
        results[w] = audit_uganda_wave_frames(
            w,
            raw_df,
            cat_df,
            served_roster.xs(w, level="t"),
            served_wave_hc=served_hc.xs(w, level="t"),
            updated_ids_for_wave=updated_ids.get(w, {}),
        )
    return results


def audit_corpus_roster_schemas(
    root: Path | None = None,
) -> tuple[list[CountryWaveRosterSchema], dict[str, Any]]:
    """Source-free static inventory of all countries' ``household_roster`` schemas.

    Inspects every country directory under ``countries_root()`` using
    ``data_scheme.yml``, wave ``data_info.yml``, ``household_roster.py``,
    ``mapping.py``, ``missing_codes_tier_a.yml``, and ``Wave.sources.uses()``.
    Reads zero raw ``.dta`` source files.

    ``category == "count_everyone"`` means that no duration column and no
    ``Departed`` was detected in the config or scripts.  It does not say that the
    questionnaire asked no membership question, or that nobody was dropped
    upstream (``upstream_filter_notes`` quotes comments where it finds them).
    ``countries_declaring_roster`` counts registrations; a country can register
    the table and supply no wave (Nepal, whose data are pending).
    """
    import lsms_library as ll

    base = Path(root) if root is not None else countries_root()
    all_country_dirs = sorted(
        p.name
        for p in base.iterdir()
        if p.is_dir() and not p.name.startswith(".") and p.name != "__pycache__"
    )
    countries_with_scheme = [
        c for c in all_country_dirs if (base / c / "_" / "data_scheme.yml").exists()
    ]
    dirs_without_scheme = [c for c in all_country_dirs if c not in countries_with_scheme]

    schemas: list[CountryWaveRosterSchema] = []
    countries_without_roster: list[str] = []

    for cname in countries_with_scheme:
        cdir = base / cname
        c_obj = ll.Country(cname, preload_panel_ids=False)
        if "household_roster" not in c_obj.data_scheme:
            countries_without_roster.append(cname)
            continue

        # Check tier-A missing-code entries with role == 'decode' touching residence
        mc_tier_a = cdir / "_" / "missing_codes_tier_a.yml"
        mc_files = _load_yaml_static(mc_tier_a).get("files", {}) if mc_tier_a.exists() else {}
        if not isinstance(mc_files, dict):
            mc_files = {}

        for w in c_obj.waves:
            wobj = c_obj[w]
            w_path = Path(wobj.file_path)
            di_path = next(
                (
                    p
                    for p in (
                        w_path / "data_info.yml",
                        w_path / "_" / "data_info.yml",
                        cdir / w / "_" / "data_info.yml",
                    )
                    if p.exists()
                ),
                None,
            )
            py_path = next(
                (
                    p
                    for p in (
                        w_path / "household_roster.py",
                        w_path / "_" / "household_roster.py",
                        cdir / w / "_" / "household_roster.py",
                    )
                    if p.exists()
                ),
                None,
            )

            hr_di = None
            try:
                if isinstance(wobj.data_info, dict):
                    hr_di = wobj.data_info.get("household_roster")
            except Exception:
                hr_di = None
            if hr_di is None and di_path is not None:
                hr_di = _load_yaml_static(di_path).get("household_roster")

            if hr_di is None and py_path is None:
                schemas.append(
                    CountryWaveRosterSchema(
                        country=cname,
                        wave=w,
                        config_kind="undeclared",
                        serves_departed=False,
                        residence_columns=(),
                        has_residence_missing_code_rule=False,
                        category="undeclared",
                        upstream_filter_notes=(),
                    )
                )
                continue

            declared_vars: set[str] = set()
            source_vars_for_res: set[str] = set()
            if isinstance(hr_di, dict):
                blocks = [hr_di]
                if isinstance(hr_di.get("dfs"), list):
                    for sub in hr_di["dfs"]:
                        if isinstance(hr_di.get(sub), dict):
                            blocks.append(hr_di[sub])
                for blk in blocks:
                    mv = blk.get("myvars")
                    if isinstance(mv, dict):
                        declared_vars.update(mv.keys())
                        for k in ("MonthsSpent", "MonthsAway", "WeeksAway"):
                            v = mv.get(k)
                            if isinstance(v, str):
                                source_vars_for_res.add(v)
                            elif isinstance(v, list) and v and isinstance(v[0], str):
                                source_vars_for_res.add(v[0])
                if isinstance(hr_di.get("derived"), dict):
                    declared_vars.update(hr_di["derived"].keys())

            uses_outputs: set[str] = set()
            try:
                u_df = wobj.sources.uses()
                if not u_df.empty and "feature" in u_df.columns:
                    u_hr = u_df[u_df["feature"] == "household_roster"]
                    uses_outputs = set(u_hr["output"].dropna().astype(str))
            except Exception:
                pass

            py_text = py_path.read_text(encoding="utf-8") if py_path else ""
            map_candidates = (
                w_path / "mapping.py",
                w_path / "_" / "mapping.py",
                cdir / "_" / f"{w}.py",
            )
            map_text = "\n".join(
                p.read_text(encoding="utf-8") for p in map_candidates if p.exists()
            )

            def _has_col(col: str) -> bool:
                if col in declared_vars or col in uses_outputs:
                    return True
                pat = rf"['\"]{col}['\"]"
                if py_text and re.search(pat, py_text):
                    return True
                if map_text and re.search(pat, map_text):
                    return True
                return False

            serves_departed = _has_col("Departed")
            res_cols = tuple(
                c for c in ("MonthsSpent", "MonthsAway", "WeeksAway") if _has_col(c)
            )
            has_rmc = False
            if mc_files and source_vars_for_res:
                for rel_file, var_rules in mc_files.items():
                    if not isinstance(var_rules, dict):
                        continue
                    if not str(rel_file).startswith(f"{w}/"):
                        continue
                    for sv in source_vars_for_res:
                        rule = var_rules.get(sv)
                        if isinstance(rule, dict) and rule.get("role") == "decode":
                            has_rmc = True
                            break
                    if has_rmc:
                        break

            if serves_departed:
                category = "departed_and_residence" if res_cols else "departed_only"
            elif res_cols:
                category = "residence_duration"
            else:
                category = "count_everyone"

            notes: list[str] = []
            if di_path is not None:
                di_text = di_path.read_text(encoding="utf-8")
                in_hr = False
                for line in di_text.splitlines():
                    if re.match(r"^household_roster\s*:", line):
                        in_hr = True
                        continue
                    if in_hr and re.match(r"^[A-Za-z0-9_]", line):
                        break
                    if in_hr and "#" in line:
                        cpart = line.split("#", 1)[1].strip()
                        if any(
                            tok in cpart.lower()
                            for tok in (
                                "stillmember",
                                "s01q00aa",
                                "departed",
                                "leaver",
                                "preroster",
                                "b09",
                                "miembro",
                                "drop",
                                "member",
                                "membership",
                            )
                        ):
                            notes.append(cpart)
            if py_text:
                for line in py_text.splitlines():
                    s = line.strip()
                    if any(
                        tok in s.lower()
                        for tok in ("in_housing", "s1q4", "s1q14", "left the household", "not in household")
                    ):
                        notes.append(s)

            schemas.append(
                CountryWaveRosterSchema(
                    country=cname,
                    wave=w,
                    config_kind="script" if py_path else "yaml",
                    serves_departed=serves_departed,
                    residence_columns=res_cols,
                    has_residence_missing_code_rule=has_rmc,
                    category=category,
                    upstream_filter_notes=tuple(notes[:6]),
                )
            )

    declared = [s for s in schemas if s.category != "undeclared"]
    summary = {
        "total_dirs_under_countries_root": len(all_country_dirs),
        "countries_with_data_scheme": len(countries_with_scheme),
        "dirs_without_data_scheme": tuple(dirs_without_scheme),
        "countries_declaring_roster": len({s.country for s in schemas}),
        "countries_without_roster": tuple(countries_without_roster),
        "countries_supplying_roster_waves": len({s.country for s in declared}),
        "declared_waves": len(declared),
        "undeclared_waves": sum(1 for s in schemas if s.category == "undeclared"),
        "departed_waves": tuple((s.country, s.wave) for s in declared if s.serves_departed),
        "months_spent_waves": sum(1 for s in declared if "MonthsSpent" in s.residence_columns),
        "months_away_waves": sum(1 for s in declared if "MonthsAway" in s.residence_columns),
        "weeks_away_waves": sum(1 for s in declared if "WeeksAway" in s.residence_columns),
        "residence_missing_code_waves": tuple(
            (s.country, s.wave) for s in declared if s.has_residence_missing_code_rule
        ),
        "count_everyone_waves": tuple(
            (s.country, s.wave) for s in declared if s.category == "count_everyone"
        ),
        "count_everyone_countries": tuple(
            sorted({s.country for s in declared if s.category == "count_everyone"})
        ),
    }
    return schemas, summary
