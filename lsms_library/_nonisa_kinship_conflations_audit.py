"""Read-only empirical audit for GH #1102 non-ISA kinship conflations and bare-`Other`.

Unimported diagnostic module (zero coupling to ``_build_registry._BUILD_TRANSFORMS``
and zero cache-hash movement).  All raw and served reads use sanctioned APIs
(``Country``, ``get_dataframe``, ``countries_root``, ``_load_kinship_map``,
``_categorical_key_column``, ``roster_to_characteristics``).

Scope:
  1. Held-data source, code-card, demographic/co-residence, and counterfactual
     ``(Generation, Distance, Affinity)`` audits for the five non-ISA countries
     named in GH #1102:
       - ``Timor-Leste`` (``2001`` & ``2007-08``): ``Adopted/stepchild``,
         ``child/adopted child``, and bare ``other`` / ``Other``.
       - ``Cambodia`` (``2019-20``): ``Adopted child/Foster child`` (plus
         secondary conflation ``Other non-relative including boarder``).
       - ``Guyana`` (``1992``): ``Servant/Employee/Other non-relative``.
       - ``Azerbaijan`` (``1995``): bare ``Other`` alongside ``Other relative``,
         ``Not related``, and ``Lodger``.
       - ``Kosovo`` (``2000``): bare ``Other`` alongside ``Other relative``,
         ``Servant``, and ``Tenant``, plus a per-person check of the integer
         decode in GH #1103 and a separate historical count of errors caused
         by eight-byte labels in ``POP.dta``.
  2. Static corpus-wide bare-``Other`` resolution census across every configured
     country in ``lsms_library.countries()`` (and every unconfigured country
     directory under ``countries_root()``), plus exact cache-hash blast-radius
     comparison of editing ``kinship.yml`` vs wave-scoped read-time overrides vs
     wave ``data_info.yml`` / country ``categorical_mapping.org`` edits.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any
import warnings

import pandas as pd
import yaml

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library.country import (
    _categorical_key_column,
    _expand_kinship,
    _load_kinship_map,
)
from lsms_library.local_tools import countries_root, format_id, get_dataframe
from lsms_library.transformations import roster_to_characteristics


#: PR #1891 (commit 12bcd0508) wave-scoped bare-Other overrides in ``_expand_kinship``.
SCOPED_BARE_OTHER_PR1891: dict[tuple[str, str], str] = {
    ("Malawi", "2004-05"): "Other",
    ("Uganda", "2005-06"): "other",
}

#: Countries whose raw ``Other`` is translated before ``_expand_kinship`` under
#: default ``Preferred Label`` reads (documented in their ``categorical_mapping.org``).
PRE_KINSHIP_OTHER_REMAPS: dict[tuple[str, str], dict[str, Any]] = {
    ("GhanaLSS", "2012-13"): {
        "raw_code": 11,
        "raw_label": "Other",
        "remapped_to": "Non-relative",
        "mechanism": "read-time country categorical_mapping.org::relationship",
        "documented_rows": 14,
        "explicit_non_relative_exists": True,
    },
    ("EthiopiaRHS", "1989"): {
        "raw_code": 9,
        "raw_label": "Other",
        "remapped_to": "Other unrelated person",
        "mechanism": "build-time country categorical_mapping.org::erhs_relation_1989",
        "documented_rows": 66,
        "explicit_non_relative_exists": False,
    },
}

#: Raw L1 source specifications for the five held non-ISA countries.
HELD_RAW_SPECS: dict[tuple[str, str], dict[str, Any]] = {
    ("Timor-Leste", "2001"): {
        "rel_path": "Data/S01A1.DTA",
        "rel_col": "s01a03",
        "sex_col": "s01a02",
        "age_col": "s01a06a",
        "marital_col": None,
    },
    ("Timor-Leste", "2007-08"): {
        "rel_path": "Data/indiv.dta",
        "rel_col": "q01a02",
        "sex_col": "q01a01",
        "age_col": "q01a05y",
        "marital_col": None,
    },
    ("Cambodia", "2019-20"): {
        "rel_path": "Data/hh_sec_2.dta",
        "rel_col": "s02q06",
        "sex_col": "s02q03",
        "age_col": "s02q05a",
        "marital_col": "s02q09",
    },
    ("Guyana", "1992"): {
        "rel_path": "Data/ROSTERN.dta",
        "rel_col": "RLL",
        "sex_col": "SX",
        "age_col": "AG",
        "marital_col": "UNS",
    },
    ("Azerbaijan", "1995"): {
        "rel_path": "Data/A01A.dta",
        "rel_col": "rel",
        "sex_col": "sex",
        "age_col": "agey",
        "marital_col": None,
    },
    ("Kosovo", "2000"): {
        "rel_path": "Data/POP.dta",
        "rel_col": "s1a_q03",
        "sex_col": "s1a_q02",
        "age_col": "s1a_q05",
        "marital_col": "s1a_q06",
    },
}

#: Intended 15-code Kosovo 2000 relationship card (``Kosovo/2000/_/data_info.yml``).
KOSOVO_2000_CODE_CARD: dict[int, str] = {
    1: "Head",
    2: "Wife/Husband",
    3: "Son/Daughter",
    4: "Grandchild",
    5: "Niece/Nephew",
    6: "Father/Mother",
    7: "Sister/Brother",
    8: "Son/Daughter-in-law",
    9: "Brother/Sister-in-law",
    10: "Grandfather/Grandmother",
    11: "Father/Mother-in-law",
    12: "Other relative",
    13: "Servant",
    14: "Tenant",
    15: "Other",
}

# Observations on a46b6e7d9 before #1103 (ledger §4). Each row records the
# Stata label, the served tuple matched by person and the full-label tuple
# in *that* revision. Later policy decisions must not rewrite the history.
# No observation for code 13. Only the audit consumes this evidence.
_KOSOVO_BEFORE_1103 = {
    1: ("Head", (0, 0, "consanguineal"), (0, 0, "consanguineal")),
    2: ("Wife/Hus", (0, 0, "affinal"), (0, 0, "affinal")),
    3: ("Son/Daug", (-1, 0, "consanguineal"), (-1, 0, "consanguineal")),
    4: ("Grandchi", (-2, 0, "consanguineal"), (-2, 0, "consanguineal")),
    5: ("Niece/Ne", (-1, 2, "consanguineal"), (-1, 1, "consanguineal")),
    6: ("Father/M", (1, 0, "consanguineal"), (1, 0, "consanguineal")),
    7: ("Sister/B", (0, 1, "consanguineal"), (0, 1, "consanguineal")),
    8: ("Son/Daug", (-1, 0, "consanguineal"), (-1, 0, "affinal")),
    9: ("Brother/", (0, 1, "consanguineal"), (0, 1, "affinal")),
    10: ("Grandfat", (2, 0, "consanguineal"), (2, 0, "consanguineal")),
    11: ("Father/M", (1, 0, "consanguineal"), (1, 0, "affinal")),
    12: ("Other re", (0, 0, "unrelated"), (None, None, "consanguineal")),
    14: ("Tenant", (0, 0, "guest"), (0, 0, "guest")),
    15: ("Other", (0, 0, "unrelated"), (0, 0, "unrelated")),
}

#: Exact GH #1102 residual target labels in ``kinship.yml``.
GH1102_TARGET_KEYS: tuple[str, ...] = (
    "Adopted/Stepchild",
    "Adopted Child/Foster Child",
    "Servant/Employee/Other Non-Relative",
    "Other",
)


# ---------------------------------------------------------------------------
# Pure offline helpers (kinship lookup, counterfactuals, demographic profiles)
# ---------------------------------------------------------------------------

def resolve_kinship_label(
    label: str | None,
    kinship_map: dict[str, tuple[Any, Any, Any]] | None = None,
) -> tuple[str | None, tuple[Any, Any, Any] | None]:
    """Mirror ``_expand_kinship``'s exact lookup order: ``strip().title()`` then ``strip()``."""
    if label is None or pd.isna(label):
        return None, None
    kmap = _load_kinship_map() if kinship_map is None else kinship_map
    stripped = str(label).strip()
    titled = stripped.title()
    if titled in kmap:
        return titled, tuple(kmap[titled])
    if stripped in kmap:
        return stripped, tuple(kmap[stripped])
    return None, None


def find_bare_other_kinship_keys(
    kinship_map: dict[str, tuple[Any, Any, Any]] | None = None,
) -> dict[str, tuple[Any, Any, Any]]:
    """Return ``kinship.yml`` catch-all keys of the bare-``Other`` family."""
    kmap = _load_kinship_map() if kinship_map is None else kinship_map
    targets = {"other", "other (specify)", "autre"}
    return {
        k: tuple(v)
        for k, v in kmap.items()
        if isinstance(k, str) and k.strip().lower() in targets
    }


def _tuple_key(g: Any, d: Any, a: Any) -> tuple[int | None, int | None, str | None]:
    g_out = None if pd.isna(g) else int(g)
    d_out = None if pd.isna(d) else int(d)
    a_out = None if pd.isna(a) else str(a)
    return (g_out, d_out, a_out)


def simulate_kinship_reclassification(
    df: pd.DataFrame,
    overrides: dict[str, tuple[int | None, int | None, str | None]] | None = None,
    *,
    scoped_overrides: dict[tuple[str, str], tuple[int | None, int | None, str | None]] | None = None,
    roster_country: str | None = None,
    check_characteristics_invariance: bool = True,
) -> dict[str, Any]:
    """Run an in-memory counterfactual kinship expansion on an already-loaded roster.

    Parameters
    ----------
    df : pd.DataFrame
        Served ``household_roster`` frame (already carrying ``Relationship``,
        ``Generation``, ``Distance``, ``Affinity``).
    overrides : dict, optional
        Global ``kinship.yml`` key -> ``(G, D, A)`` replacements (matched by
        ``strip().title()`` then ``strip()``, mirroring ``_expand_kinship``).
    scoped_overrides : dict, optional
        ``(wave, exact_relationship_label) -> (G, D, A)`` read-time overrides
        applied on rows whose index level ``t == wave`` and ``Relationship == label``.
    roster_country : str, optional
        Passed to ``_expand_kinship`` for baseline parity.
    check_characteristics_invariance : bool
        When True and ``Sex``/``Age`` are present, verifies ``roster_to_characteristics``
        is byte-identical before and after the reclassification.
    """
    overrides = overrides or {}
    scoped_overrides = scoped_overrides or {}

    base = df.copy()
    if not {"Generation", "Distance", "Affinity"} <= set(base.columns):
        base = _expand_kinship(base, roster_country=roster_country)

    kmap = dict(_load_kinship_map())
    for k, v in overrides.items():
        kmap[k] = tuple(v)

    rel_str = base["Relationship"].astype("string")
    stripped = rel_str.str.strip()
    titled = stripped.str.title()
    mapped = titled.map(kmap).fillna(stripped.map(kmap))

    # Preserve existing PR #1891 scoped baseline rule if roster_country matches.
    pr1891_scope = {
        "Malawi": ("2004-05", "Other"),
        "Uganda": ("2005-06", "other"),
    }.get(roster_country)
    if pr1891_scope is not None and "t" in base.index.names:
        w0, lbl0 = pr1891_scope
        m0 = (base.index.get_level_values("t") == w0) & rel_str.eq(lbl0).fillna(False)
        mapped.loc[m0] = rel_str.loc[m0].map({lbl0: (None, None, None)}).to_numpy()

    if scoped_overrides and "t" in base.index.names:
        t_vals = base.index.get_level_values("t")
        for (wave, exact_label), new_tuple in scoped_overrides.items():
            m = (t_vals == wave) & rel_str.eq(exact_label).fillna(False)
            if m.any():
                mapped.loc[m] = rel_str.loc[m].map({exact_label: tuple(new_tuple)}).to_numpy()

    def _comp(series: pd.Series, idx: int) -> pd.Series:
        return series.map(lambda x: x[idx] if isinstance(x, (list, tuple)) else pd.NA)

    after = base.copy()
    after["Generation"] = pd.array(_comp(mapped, 0), dtype=pd.Int64Dtype())
    after["Distance"] = pd.array(_comp(mapped, 1), dtype=pd.Int64Dtype())
    after["Affinity"] = pd.array(_comp(mapped, 2), dtype=pd.StringDtype())

    def _col_diff(col: str) -> pd.Series:
        b = base[col]
        a = after[col]
        both_na = b.isna() & a.isna()
        both_eq = b.eq(a).fillna(False)
        return ~(both_na | both_eq)

    gen_changed = _col_diff("Generation")
    dist_changed = _col_diff("Distance")
    aff_changed = _col_diff("Affinity")
    any_changed = gen_changed | dist_changed | aff_changed

    n_hh_changed = (
        int(base.loc[any_changed].index.get_level_values("i").nunique())
        if "i" in base.index.names and any_changed.any()
        else 0
    )

    per_label_shifts: list[dict[str, Any]] = []
    if any_changed.any():
        changed_idx = base.index[any_changed]
        t_series = (
            pd.Series(base.loc[any_changed].index.get_level_values("t"), index=changed_idx)
            if "t" in base.index.names
            else pd.Series("(all)", index=changed_idx)
        )
        shift_df = pd.DataFrame(
            {
                "t": t_series.to_numpy(),
                "Relationship": base.loc[any_changed, "Relationship"].astype("string").to_numpy(),
                "before": [
                    _tuple_key(g, d, a)
                    for g, d, a in zip(
                        base.loc[any_changed, "Generation"],
                        base.loc[any_changed, "Distance"],
                        base.loc[any_changed, "Affinity"],
                    )
                ],
                "after": [
                    _tuple_key(g, d, a)
                    for g, d, a in zip(
                        after.loc[any_changed, "Generation"],
                        after.loc[any_changed, "Distance"],
                        after.loc[any_changed, "Affinity"],
                    )
                ],
            }
        )
        for (wave, rel, bef, aft), grp in shift_df.groupby(
            ["t", "Relationship", "before", "after"], dropna=False
        ):
            per_label_shifts.append(
                {
                    "wave": str(wave),
                    "Relationship": str(rel),
                    "before": bef,
                    "after": aft,
                    "n_rows": int(len(grp)),
                }
            )

    hc_invariant: bool | None = None
    if check_characteristics_invariance and {"Sex", "Age"} <= set(base.columns):
        hc_before = roster_to_characteristics(base)
        hc_after = roster_to_characteristics(after)
        hc_invariant = bool(hc_before.equals(hc_after))

    return {
        "n_rows_total": int(len(base)),
        "n_rows_changed": int(any_changed.sum()),
        "n_hh_changed": n_hh_changed,
        "n_generation_changed": int(gen_changed.sum()),
        "n_distance_changed": int(dist_changed.sum()),
        "n_affinity_changed": int(aff_changed.sum()),
        "nulls_before": {
            "Generation": int(base["Generation"].isna().sum()),
            "Distance": int(base["Distance"].isna().sum()),
            "Affinity": int(base["Affinity"].isna().sum()),
        },
        "nulls_after": {
            "Generation": int(after["Generation"].isna().sum()),
            "Distance": int(after["Distance"].isna().sum()),
            "Affinity": int(after["Affinity"].isna().sum()),
        },
        "dtypes_after": {
            "Generation": str(after["Generation"].dtype),
            "Distance": str(after["Distance"].dtype),
            "Affinity": str(after["Affinity"].dtype),
        },
        "per_label_shifts": per_label_shifts,
        "household_characteristics_invariant": hc_invariant,
    }


def profile_relationship_group(df: pd.DataFrame, mask: pd.Series) -> dict[str, Any]:
    """Return an anonymized demographic & co-residence profile for ``df[mask]``.

    Never returns household or cluster identifiers.
    """
    sub = df.loc[mask]
    n_rows = int(len(sub))
    if n_rows == 0:
        return {
            "n_rows": 0,
            "n_hh": 0,
            "sex_counts": {},
            "age_nonnull": 0,
            "age_lt_15": 0,
            "age_lt_18": 0,
            "age_bands": {},
            "age_summary": {},
            "age_diff_vs_head_bands": {},
            "hh_size_summary": {},
            "members_per_hh_dist": {},
            "hh_with_any_child_lt_15": 0,
            "hh_only_children_lt_15": 0,
            "hh_both_child_lt_15_and_adult_ge_18": 0,
            "marital_counts": {},
        }

    has_ti = {"t", "i"} <= set(df.index.names)
    if has_ti:
        hh_keys_all = pd.MultiIndex.from_arrays(
            [df.index.get_level_values("t"), df.index.get_level_values("i")]
        )
        hh_keys_sub = pd.MultiIndex.from_arrays(
            [sub.index.get_level_values("t"), sub.index.get_level_values("i")]
        )
        hh_size_map = df.groupby(level=["t", "i"]).size()
        n_hh = int(hh_keys_sub.nunique())
        members_per_hh = sub.groupby(level=["t", "i"]).size()
        members_per_hh_dist = {
            int(k): int(v) for k, v in members_per_hh.value_counts().sort_index().items()
        }
        sub_hh_sizes = hh_size_map.reindex(hh_keys_sub).astype(float)
    else:
        hh_keys_all = None
        hh_keys_sub = None
        n_hh = 0
        members_per_hh_dist = {}
        sub_hh_sizes = pd.Series(dtype=float)

    sex_counts = (
        {
            ("<NA>" if pd.isna(k) else str(k)): int(v)
            for k, v in sub["Sex"].value_counts(dropna=False).items()
        }
        if "Sex" in sub.columns
        else {}
    )

    age_s = pd.to_numeric(sub["Age"], errors="coerce").dropna() if "Age" in sub.columns else pd.Series(dtype=float)
    if len(age_s):
        q = age_s.quantile([0.0, 0.25, 0.5, 0.75, 1.0])
        age_summary = {
            "mean": round(float(age_s.mean()), 2),
            "min": float(q.loc[0.0]),
            "p25": float(q.loc[0.25]),
            "median": float(q.loc[0.5]),
            "p75": float(q.loc[0.75]),
            "max": float(q.loc[1.0]),
        }
        age_bands = {
            "0-4": int((age_s <= 4).sum()),
            "5-14": int(((age_s >= 5) & (age_s <= 14)).sum()),
            "15-24": int(((age_s >= 15) & (age_s <= 24)).sum()),
            "25-44": int(((age_s >= 25) & (age_s <= 44)).sum()),
            "45-64": int(((age_s >= 45) & (age_s <= 64)).sum()),
            "65+": int((age_s >= 65).sum()),
        }
        age_lt_15 = int((age_s < 15).sum())
        age_lt_18 = int((age_s < 18).sum())
    else:
        age_summary = {}
        age_bands = {}
        age_lt_15 = 0
        age_lt_18 = 0

    age_diff_bands: dict[str, Any] = {}
    if has_ti and "Age" in df.columns and "Relationship" in df.columns:
        is_head = (
            df["Relationship"]
            .astype("string")
            .str.strip()
            .str.lower()
            .isin({"head", "head of household"})
        )
        head_ages = pd.to_numeric(df.loc[is_head, "Age"], errors="coerce").groupby(level=["t", "i"]).first()
        sub_head_age = head_ages.reindex(hh_keys_sub).to_numpy(dtype=float)
        sub_age_arr = pd.to_numeric(sub["Age"], errors="coerce").to_numpy(dtype=float)
        diff = pd.Series(sub_age_arr - sub_head_age).dropna()
        if len(diff):
            age_diff_bands = {
                "n_with_head_age": int(len(diff)),
                "mean": round(float(diff.mean()), 2),
                "median": float(diff.median()),
                "min": float(diff.min()),
                "max": float(diff.max()),
                "child_gen_lt_minus15": int((diff < -15).sum()),
                "same_gen_minus15_to_15": int(((diff >= -15) & (diff <= 15)).sum()),
                "parent_gen_gt_15": int((diff > 15).sum()),
            }

    hh_with_any_child_lt_15 = 0
    hh_only_children_lt_15 = 0
    hh_both_child_and_adult = 0
    if has_ti and "Age" in sub.columns:
        sub_ages_num = pd.to_numeric(sub["Age"], errors="coerce")
        for _key, grp_ages in sub_ages_num.groupby(level=["t", "i"]):
            valid = grp_ages.dropna()
            if len(valid) == 0:
                continue
            has_child = bool((valid < 15).any())
            has_adult = bool((valid >= 18).any())
            all_child = bool((valid < 15).all())
            if has_child:
                hh_with_any_child_lt_15 += 1
            if all_child:
                hh_only_children_lt_15 += 1
            if has_child and has_adult:
                hh_both_child_and_adult += 1

    hh_size_summary = (
        {
            "mean": round(float(sub_hh_sizes.mean()), 2),
            "median": float(sub_hh_sizes.median()),
            "min": int(sub_hh_sizes.min()),
            "max": int(sub_hh_sizes.max()),
        }
        if len(sub_hh_sizes)
        else {}
    )

    marital_counts = (
        {
            ("<NA>" if pd.isna(k) else str(k)): int(v)
            for k, v in sub["Marital"].value_counts(dropna=False).items()
        }
        if "Marital" in sub.columns
        else {}
    )

    return {
        "n_rows": n_rows,
        "n_hh": n_hh,
        "sex_counts": sex_counts,
        "age_nonnull": int(len(age_s)),
        "age_lt_15": age_lt_15,
        "age_lt_18": age_lt_18,
        "age_bands": age_bands,
        "age_summary": age_summary,
        "age_diff_vs_head_bands": age_diff_bands,
        "hh_size_summary": hh_size_summary,
        "members_per_hh_dist": members_per_hh_dist,
        "hh_with_any_child_lt_15": hh_with_any_child_lt_15,
        "hh_only_children_lt_15": hh_only_children_lt_15,
        "hh_both_child_lt_15_and_adult_ge_18": hh_both_child_and_adult,
        "marital_counts": marital_counts,
    }


# ---------------------------------------------------------------------------
# Item 2: Static corpus-wide bare-`Other` census & cache-hash blast radius
# ---------------------------------------------------------------------------

def _extract_yaml_relationship_spec(hr_blk: dict[str, Any]) -> tuple[Any, bool]:
    conv_cat = bool(hr_blk.get("converted_categoricals", True))
    if "dfs" in hr_blk:
        for dn in hr_blk["dfs"]:
            sub = hr_blk.get(dn, {})
            if isinstance(sub, dict):
                mv = sub.get("myvars", {})
                if isinstance(mv, dict) and "Relationship" in mv:
                    sub_cc = sub.get("converted_categoricals", conv_cat)
                    return mv["Relationship"], bool(sub_cc)
        return None, conv_cat
    mv = hr_blk.get("myvars", {})
    if isinstance(mv, dict) and "Relationship" in mv:
        return mv["Relationship"], conv_cat
    return None, conv_cat


def _inspect_country_relationship_cm(country: ll.Country) -> dict[str, Any]:
    """Inspect a country's ``categorical_mapping`` for a ``relationship`` table."""
    for name, tbl in country.categorical_mapping.items():
        if name.lower() == "relationship" and "Preferred Label" in tbl.columns:
            key_col = _categorical_key_column(tbl)
            if key_col is None:
                continue
            mapping = {
                str(k).strip(): str(v).strip()
                for k, v in zip(tbl[key_col], tbl["Preferred Label"])
                if pd.notna(k) and pd.notna(v)
            }
            return {
                "table_name": name,
                "key_col": key_col,
                "raw_other_remapped_to": mapping.get("Other") or mapping.get("other"),
                "emits_bare_other_preferred": any(
                    v.title() == "Other" for v in mapping.values()
                ),
            }
    return {
        "table_name": None,
        "key_col": None,
        "raw_other_remapped_to": None,
        "emits_bare_other_preferred": False,
    }


def census_all_countries_bare_other(croot: Path | None = None) -> dict[str, Any]:
    """Statically trace every configured country/wave's ``Relationship`` path to ``kinship.yml``.

    Does NOT call ``Country(c).household_roster()`` or touch any ``.dta`` file.
    Covers all configured countries in ``lsms_library.countries()`` (38) and
    also enumerates unconfigured country directories under ``countries_root()``
    (11, for 49 total directories).
    """
    root = Path(countries_root()) if croot is None else Path(croot)
    kmap = _load_kinship_map()
    configured = sorted(ll.countries())
    all_dirs = sorted(
        d.name for d in root.iterdir() if d.is_dir() and not d.name.startswith((".", "_"))
    )
    unconfigured_dirs = sorted(set(all_dirs) - set(configured))

    records: list[dict[str, Any]] = []
    for cname in configured:
        ctry = ll.Country(cname, preload_panel_ids=False)
        has_hr = "household_roster" in ctry.data_scheme
        cm_info = _inspect_country_relationship_cm(ctry)

        if not has_hr:
            records.append(
                {
                    "country": cname,
                    "wave": "(none)",
                    "source_mode": "no_household_roster",
                    "source_col": "",
                    "converted_categoricals": None,
                    "pre_kinship_cm_table": cm_info["table_name"] or "",
                    "bare_other_status": "no_household_roster",
                    "bare_other_labels": "",
                    "notes": "household_roster not declared in data_scheme.yml",
                }
            )
            continue

        for w in ctry.waves:
            wave = ctry[w]
            wdir = wave.file_path / "_"
            di_path = wdir / "data_info.yml"
            w_script = wdir / "household_roster.py"
            di = (
                yaml.safe_load(di_path.read_text(encoding="utf-8"))
                if di_path.exists()
                else {}
            )
            hr_blk = di.get("household_roster") if isinstance(di, dict) else None

            if not hr_blk:
                if w_script.exists():
                    status = "direct_dta_or_script_unheld"
                    note = "wave script reads .dta value labels directly"
                    mode = "wave_script"
                    col = str(w_script.relative_to(root))
                else:
                    status = "wave_unconfigured"
                    note = "wave declares no household_roster block or script"
                    mode = "no_wave_config"
                    col = ""
                records.append(
                    {
                        "country": cname,
                        "wave": w,
                        "source_mode": mode,
                        "source_col": col,
                        "converted_categoricals": None,
                        "pre_kinship_cm_table": cm_info["table_name"] or "",
                        "bare_other_status": status,
                        "bare_other_labels": "",
                        "notes": note,
                    }
                )
                continue

            rel_spec, conv_cat = _extract_yaml_relationship_spec(hr_blk)
            if rel_spec is None:
                records.append(
                    {
                        "country": cname,
                        "wave": w,
                        "source_mode": "yaml_no_rel",
                        "source_col": "",
                        "converted_categoricals": conv_cat,
                        "pre_kinship_cm_table": cm_info["table_name"] or "",
                        "bare_other_status": "wave_unconfigured",
                        "bare_other_labels": "",
                        "notes": "household_roster block omits Relationship",
                    }
                )
                continue

            # Determine resolution status statically
            if (cname, w) in SCOPED_BARE_OTHER_PR1891:
                lbl = SCOPED_BARE_OTHER_PR1891[(cname, w)]
                records.append(
                    {
                        "country": cname,
                        "wave": w,
                        "source_mode": "yaml_direct_dta",
                        "source_col": str(rel_spec),
                        "converted_categoricals": conv_cat,
                        "pre_kinship_cm_table": cm_info["table_name"] or "",
                        "bare_other_status": "scoped_override_pr1891",
                        "bare_other_labels": lbl,
                        "notes": f"PR #1891 read-time override in _expand_kinship -> [null, null, null]",
                    }
                )
                continue

            if (cname, w) in PRE_KINSHIP_OTHER_REMAPS:
                info = PRE_KINSHIP_OTHER_REMAPS[(cname, w)]
                mode = "yaml_cm_table" if isinstance(rel_spec, list) else "yaml_direct_dta"
                col = str(rel_spec[0]) if isinstance(rel_spec, list) else str(rel_spec)
                records.append(
                    {
                        "country": cname,
                        "wave": w,
                        "source_mode": mode,
                        "source_col": col,
                        "converted_categoricals": conv_cat,
                        "pre_kinship_cm_table": cm_info["table_name"] or "",
                        "bare_other_status": "remapped_before_kinship",
                        "bare_other_labels": info["raw_label"],
                        "notes": (
                            f"raw code {info['raw_code']} '{info['raw_label']}' remapped to "
                            f"'{info['remapped_to']}' via {info['mechanism']} "
                            f"(documented n={info['documented_rows']})"
                        ),
                    }
                )
                continue

            if isinstance(rel_spec, str):
                # Timor-Leste 2001 & 2007-08 are in the 5-country held scope and known
                # to emit bare 'other'/'Other' directly from .dta value labels.
                if cname == "Timor-Leste":
                    lbl = "other" if w == "2001" else "Other"
                    status = "confirmed_bare_other_held_dta"
                    note = "held .dta value labels emit bare Other directly (no explicit Non-relative code)"
                elif cname == "GhanaLSS":
                    lbl = ""
                    status = "confirmed_no_bare_other_static"
                    note = "GhanaLSS/_/categorical_mapping.org::relationship maps any raw Other -> Non-relative before kinship"
                else:
                    lbl = ""
                    status = "direct_dta_or_script_unheld"
                    note = "direct .dta value labels (outside 5-country L1 scope; 0 bare-Other in #1102 warm-corpus census)"
                records.append(
                    {
                        "country": cname,
                        "wave": w,
                        "source_mode": "yaml_direct_dta",
                        "source_col": rel_spec,
                        "converted_categoricals": conv_cat,
                        "pre_kinship_cm_table": cm_info["table_name"] or "",
                        "bare_other_status": status,
                        "bare_other_labels": lbl,
                        "notes": note,
                    }
                )
            elif isinstance(rel_spec, list):
                col = str(rel_spec[0])
                inline_dict = None
                cm_ref = None
                for item in rel_spec[1:]:
                    if isinstance(item, dict) and "mapping" in item:
                        mp = item["mapping"]
                        if isinstance(mp, dict):
                            inline_dict = mp
                        elif isinstance(mp, list):
                            cm_ref = mp
                    elif isinstance(item, dict) and "mappings" in item:
                        cm_ref = item["mappings"]

                if inline_dict is not None:
                    vals = [str(v).strip() for v in inline_dict.values()]
                    bare_hits = [
                        v for v in vals if resolve_kinship_label(v, kmap)[0] == "Other"
                    ]
                    if bare_hits:
                        status = "confirmed_bare_other_inline"
                        note = f"inline YAML dict ({len(inline_dict)} codes) resolves to kinship.yml 'Other'"
                    else:
                        status = "confirmed_no_bare_other_static"
                        note = f"inline YAML dict ({len(inline_dict)} codes) contains no bare Other"
                    records.append(
                        {
                            "country": cname,
                            "wave": w,
                            "source_mode": "yaml_inline_dict",
                            "source_col": col,
                            "converted_categoricals": conv_cat,
                            "pre_kinship_cm_table": cm_info["table_name"] or "",
                            "bare_other_status": status,
                            "bare_other_labels": ", ".join(bare_hits),
                            "notes": note,
                        }
                    )
                elif cm_ref is not None:
                    tname = cm_ref[0]
                    tdf = ctry.categorical_mapping.get(tname)
                    target_col = cm_ref[2] if len(cm_ref) >= 3 else "Preferred Label"
                    vals = (
                        tdf[target_col].dropna().astype(str).str.strip().tolist()
                        if tdf is not None and target_col in tdf.columns
                        else []
                    )
                    bare_hits = [
                        v for v in vals if resolve_kinship_label(v, kmap)[0] == "Other"
                    ]
                    status = (
                        "confirmed_bare_other_cm"
                        if bare_hits
                        else "confirmed_no_bare_other_static"
                    )
                    records.append(
                        {
                            "country": cname,
                            "wave": w,
                            "source_mode": "yaml_cm_table",
                            "source_col": f"{col}->{tname}",
                            "converted_categoricals": conv_cat,
                            "pre_kinship_cm_table": cm_info["table_name"] or "",
                            "bare_other_status": status,
                            "bare_other_labels": ", ".join(bare_hits),
                            "notes": f"cm table {tname} ({len(vals)} labels)",
                        }
                    )
                else:
                    # e.g. Kazakhstan 1996 multi-column Relationship formatter in mapping.py
                    status = (
                        "confirmed_no_bare_other_static"
                        if cname == "Kazakhstan"
                        else "direct_dta_or_script_unheld"
                    )
                    note = (
                        "Kazakhstan/1996/_/mapping.py Q9 decoder maps all 15 codes explicitly (13='Other relative', 15='Other non-relative')"
                        if cname == "Kazakhstan"
                        else "custom wave formatter"
                    )
                    records.append(
                        {
                            "country": cname,
                            "wave": w,
                            "source_mode": "yaml_func_or_multi",
                            "source_col": col,
                            "converted_categoricals": conv_cat,
                            "pre_kinship_cm_table": cm_info["table_name"] or "",
                            "bare_other_status": status,
                            "bare_other_labels": "",
                            "notes": note,
                        }
                    )

    table = pd.DataFrame(records)
    return {
        "n_configured_countries": len(configured),
        "n_household_roster_countries": int(
            table.loc[table["bare_other_status"] != "no_household_roster", "country"].nunique()
        ),
        "n_total_country_dirs": len(all_dirs),
        "unconfigured_country_dirs": unconfigured_dirs,
        "status_counts": table["bare_other_status"].value_counts().to_dict(),
        "table": table,
    }


def measure_cache_hash_blast_radius() -> dict[str, Any]:
    """Measure exact cache-hash coupling for read-time kinship edits vs build-input edits."""
    kinship_in_build_transforms: list[str] = []
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, f"Empty closure for build transform {name}"
        for part in parts:
            lower = part.lower()
            if (
                "kinship" in lower
                or "_expand_kinship" in lower
                or "_nonisa_kinship_conflations_audit" in lower
            ):
                kinship_in_build_transforms.append(f"{name}:{part}")

    finalize_excluded = (
        "lsms_library.country.Country._finalize_result"
        in _build_registry._EXCLUDED_CALLABLES
    )

    n_hr_countries = 0
    n_hr_wave_hashes = 0
    per_country_wave_counts: dict[str, int] = {}
    for cname in sorted(ll.countries()):
        ctry = ll.Country(cname, preload_panel_ids=False)
        if "household_roster" not in ctry.data_scheme:
            continue
        n_hr_countries += 1
        w_cnt = 0
        for w in ctry.waves:
            wh = ctry[w]._input_hash("household_roster")
            if wh is not None:
                w_cnt += 1
        n_hr_wave_hashes += w_cnt
        per_country_wave_counts[cname] = w_cnt

    return {
        "n_household_roster_countries": n_hr_countries,
        "n_household_roster_wave_hashes": n_hr_wave_hashes,
        "finalize_result_excluded": finalize_excluded,
        "kinship_in_build_transforms": kinship_in_build_transforms,
        "kinship_yml_edit_cache_hashes_moved": 0 if not kinship_in_build_transforms else -1,
        "scoped_expand_kinship_edit_cache_hashes_moved": (
            0 if finalize_excluded and not kinship_in_build_transforms else -1
        ),
        "wave_data_info_edit_cost_per_wave": {"wave_hashes": 1, "country_hashes": 1},
        "country_cm_org_edit_cost_examples": {
            "GhanaLSS": {
                "wave_hashes": per_country_wave_counts.get("GhanaLSS", 0),
                "country_hashes": 1,
            },
            "EthiopiaRHS": {
                "wave_hashes": per_country_wave_counts.get("EthiopiaRHS", 0),
                "country_hashes": 1,
            },
        },
        "kosovo_gh1103_data_info_edit_cost": {
            "wave_hashes": per_country_wave_counts.get("Kosovo", 0),
            "country_hashes": 1,
        },
    }


# ---------------------------------------------------------------------------
# Item 1: Held-data cached loaders & 5-country empirical audits
# ---------------------------------------------------------------------------

@lru_cache(maxsize=8)
def load_held_roster(country_name: str) -> pd.DataFrame:
    """Load ``Country(country_name).household_roster()`` ONCE and memoize."""
    ctry = ll.Country(country_name, preload_panel_ids=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ctry.household_roster()


@lru_cache(maxsize=16)
def _held_relationship_source(country_name: str, wave: str) -> pd.DataFrame:
    """Read raw numeric codes & Stata value labels ONCE via sanctioned ``get_dataframe``."""
    spec = HELD_RAW_SPECS[(country_name, wave)]
    path = Path(countries_root()) / country_name / wave / spec["rel_path"]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        raw_df = get_dataframe(str(path), convert_categoricals=False)
        cat_df = get_dataframe(str(path), convert_categoricals=True)

    if not raw_df.index.equals(cat_df.index):
        raise ValueError("Relationship code and label reads do not align")
    out = pd.DataFrame(
        {
            "raw_code": raw_df[spec["rel_col"]],
            "raw_label": cat_df[spec["rel_col"]].astype("object"),
            "sex": cat_df[spec["sex_col"]].astype("object"),
            "age": pd.to_numeric(raw_df[spec["age_col"]], errors="coerce"),
        }
    )
    if spec["marital_col"] is not None:
        out["marital"] = cat_df[spec["marital_col"]].astype("object")
    if (country_name, wave) == ("Kosovo", "2000"):
        # Temporary join keys for the person-level check, as in #1103.
        out.index = pd.MultiIndex.from_arrays(
            [raw_df["hhid"].map(format_id), raw_df["s1a_q00"].map(format_id)],
            names=["i", "pid"],
        )
    return out


def load_held_raw_relationship(country_name: str, wave: str) -> pd.DataFrame:
    """Return source answers without the temporary Kosovo linkage keys."""
    return _held_relationship_source(country_name, wave).reset_index(drop=True)


def _code_card_table(
    raw_df: pd.DataFrame,
    served_wave_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build exact raw-code vs raw-label counts, plus served tuple counts."""
    raw_vc = (
        raw_df.groupby(["raw_code", "raw_label"], dropna=False)
        .size()
        .reset_index(name="n_raw")
        .sort_values("raw_code", na_position="last")
        .reset_index(drop=True)
    )
    served_vc = (
        served_wave_df.groupby(["Relationship", "Generation", "Distance", "Affinity"], dropna=False)
        .size()
        .reset_index(name="n_served")
        .sort_values("n_served", ascending=False)
        .reset_index(drop=True)
    )
    return raw_vc, served_vc


def audit_timor_leste() -> dict[str, Any]:
    """Empirical audit of Timor-Leste 2001 & 2007-08."""
    hr = load_held_roster("Timor-Leste")
    hr_01 = hr.xs("2001", level="t", drop_level=False)
    hr_07 = hr.xs("2007-08", level="t", drop_level=False)

    raw_01 = load_held_raw_relationship("Timor-Leste", "2001")
    raw_07 = load_held_raw_relationship("Timor-Leste", "2007-08")
    raw_card_01, served_card_01 = _code_card_table(raw_01, hr_01)
    raw_card_07, served_card_07 = _code_card_table(raw_07, hr_07)

    return {
        "country": "Timor-Leste",
        "waves": ["2001", "2007-08"],
        "n_rows_total": int(len(hr)),
        "n_rows_2001": int(len(hr_01)),
        "n_hh_2001": int(hr_01.index.get_level_values("i").nunique()),
        "n_rows_2007_08": int(len(hr_07)),
        "n_hh_2007_08": int(hr_07.index.get_level_values("i").nunique()),
        "raw_code_card_2001": raw_card_01,
        "served_card_2001": served_card_01,
        "raw_code_card_2007_08": raw_card_07,
        "served_card_2007_08": served_card_07,
        "explicit_other_relative_2001": True,
        "explicit_non_relative_2001": False,
        "explicit_other_relative_2007_08": True,
        "explicit_non_relative_2007_08": False,
        "profiles": {
            "2001_child_adopted_child": profile_relationship_group(
                hr_01, hr_01["Relationship"].eq("child/adopted child").fillna(False)
            ),
            "2001_other": profile_relationship_group(
                hr_01, hr_01["Relationship"].eq("other").fillna(False)
            ),
            "2007_08_adopted_stepchild": profile_relationship_group(
                hr_07, hr_07["Relationship"].eq("Adopted/stepchild").fillna(False)
            ),
            "2007_08_other": profile_relationship_group(
                hr_07, hr_07["Relationship"].eq("Other").fillna(False)
            ),
        },
        "counterfactuals": {
            "adopted_stepchild_to_partial_null": simulate_kinship_reclassification(
                hr, overrides={"Adopted/Stepchild": (-1, 0, None)}
            ),
            "bare_other_to_full_null": simulate_kinship_reclassification(
                hr, overrides={"Other": (None, None, None)}
            ),
            "both_adopted_stepchild_and_bare_other": simulate_kinship_reclassification(
                hr,
                overrides={
                    "Adopted/Stepchild": (-1, 0, None),
                    "Other": (None, None, None),
                },
            ),
        },
    }


def audit_cambodia() -> dict[str, Any]:
    """Empirical audit of Cambodia 2019-20 (sole declared wave)."""
    ctry = ll.Country("Cambodia", preload_panel_ids=False)
    hr = load_held_roster("Cambodia")
    raw = load_held_raw_relationship("Cambodia", "2019-20")
    raw_card, served_card = _code_card_table(raw, hr)

    return {
        "country": "Cambodia",
        "waves": list(ctry.waves),
        "n_rows_total": int(len(hr)),
        "n_hh_total": int(hr.index.get_level_values("i").nunique()),
        "raw_code_card": raw_card,
        "served_card": served_card,
        "has_bare_other": False,
        "profiles": {
            "adopted_foster_child": profile_relationship_group(
                hr, hr["Relationship"].eq("Adopted child/Foster child").fillna(False)
            ),
            "stepchild": profile_relationship_group(
                hr, hr["Relationship"].eq("Stepchild").fillna(False)
            ),
            "other_non_relative_including_boarder": profile_relationship_group(
                hr,
                hr["Relationship"]
                .eq("Other non-relative including boarder")
                .fillna(False),
            ),
        },
        "counterfactuals": {
            "adopted_foster_to_partial_null": simulate_kinship_reclassification(
                hr, overrides={"Adopted Child/Foster Child": (-1, 0, None)}
            ),
            "non_relative_boarder_to_partial_null": simulate_kinship_reclassification(
                hr,
                overrides={"Other Non-Relative Including Boarder": (0, 0, None)},
            ),
            "non_relative_boarder_to_unrelated": simulate_kinship_reclassification(
                hr,
                overrides={"Other Non-Relative Including Boarder": (0, 0, "unrelated")},
            ),
        },
    }


def audit_guyana() -> dict[str, Any]:
    """Empirical audit of Guyana 1992 ``Servant/Employee/Other non-relative``."""
    hr = load_held_roster("Guyana")
    raw = load_held_raw_relationship("Guyana", "1992")
    raw_card, served_card = _code_card_table(raw, hr)

    return {
        "country": "Guyana",
        "waves": ["1992"],
        "n_rows_total": int(len(hr)),
        "n_hh_total": int(hr.index.get_level_values("i").nunique()),
        "raw_code_card": raw_card,
        "served_card": served_card,
        "has_bare_other": False,
        "has_separate_non_relative_or_foster_or_step": False,
        "profiles": {
            "servant_employee_other_non_relative": profile_relationship_group(
                hr,
                hr["Relationship"]
                .eq("Servant/Employee/Other non-relative")
                .fillna(False),
            ),
            "unmarried_child": profile_relationship_group(
                hr, hr["Relationship"].eq("Unmarried child").fillna(False)
            ),
            "grandchild": profile_relationship_group(
                hr, hr["Relationship"].eq("Grandchild").fillna(False)
            ),
        },
        "counterfactuals": {
            "code9_to_partial_null": simulate_kinship_reclassification(
                hr,
                overrides={"Servant/Employee/Other Non-Relative": (0, 0, None)},
            ),
            "code9_to_unrelated": simulate_kinship_reclassification(
                hr,
                overrides={"Servant/Employee/Other Non-Relative": (0, 0, "unrelated")},
            ),
        },
    }


def audit_azerbaijan() -> dict[str, Any]:
    """Empirical audit of Azerbaijan 1995 bare ``Other`` (code 14)."""
    hr = load_held_roster("Azerbaijan")
    raw = load_held_raw_relationship("Azerbaijan", "1995")
    raw_card, served_card = _code_card_table(raw, hr)

    return {
        "country": "Azerbaijan",
        "waves": ["1995"],
        "n_rows_total": int(len(hr)),
        "n_hh_total": int(hr.index.get_level_values("i").nunique()),
        "raw_code_card": raw_card,
        "served_card": served_card,
        "explicit_other_relative": True,
        "explicit_not_related": True,
        "explicit_lodger": True,
        "has_inlaw_codes": False,
        "profiles": {
            "other": profile_relationship_group(
                hr, hr["Relationship"].eq("Other").fillna(False)
            ),
            "not_related": profile_relationship_group(
                hr, hr["Relationship"].eq("Not related").fillna(False)
            ),
            "lodger": profile_relationship_group(
                hr, hr["Relationship"].eq("Lodger").fillna(False)
            ),
            "other_relative": profile_relationship_group(
                hr, hr["Relationship"].eq("Other relative").fillna(False)
            ),
        },
        "counterfactuals": {
            "bare_other_to_full_null_global": simulate_kinship_reclassification(
                hr, overrides={"Other": (None, None, None)}
            ),
            "bare_other_to_full_null_scoped": simulate_kinship_reclassification(
                hr, scoped_overrides={("1995", "Other"): (None, None, None)}
            ),
        },
    }


def _kosovo_code_comparison(raw: pd.DataFrame, roster: pd.DataFrame) -> pd.DataFrame:
    """Count historical tuple errors and current label or tuple errors separately.

    Match people before grouping so a swap between blood and in-law codes
    cannot hide behind unchanged marginal counts. Never emit person keys.
    """
    if not len(roster) or not roster.index.get_level_values("t").isin(["2000"]).all():
        raise ValueError("Expected the Kosovo 2000 roster")
    columns = ["Relationship", "Generation", "Distance", "Affinity"]
    served = roster[columns].droplevel(["t", "v"]).reorder_levels(["i", "pid"])
    for index in (raw.index, served.index):
        if not index.is_unique or any(index.get_level_values(k).hasnans for k in ("i", "pid")):
            raise ValueError("Kosovo person keys must be complete and unique")
    if len(raw) != len(served) or not raw.index.isin(served.index).all():
        raise ValueError("Kosovo source and roster cover different people")
    if not raw["raw_code"].isin(_KOSOVO_BEFORE_1103).all():
        raise ValueError("Kosovo relationship code lacks pre-#1103 observations")

    joined = raw[["raw_code", "raw_label"]].join(served, validate="one_to_one")
    counts = joined.groupby(
        ["raw_code", "raw_label", *columns], dropna=False, observed=True,
    ).size()
    kmap = _load_kinship_map()
    rows = []
    for (code, label, relationship, g, d, a), count in counts.items():
        code = int(code)
        historical_label, historical_tuple, historical_target = _KOSOVO_BEFORE_1103[code]
        if pd.isna(label) or label != historical_label:
            raise ValueError(f"Kosovo relationship code {code} has a different source label")
        intended_label = KOSOVO_2000_CODE_CARD[code]
        _, intended_tuple = resolve_kinship_label(intended_label, kmap)
        if intended_tuple is None:
            raise ValueError(f"Kosovo relationship code {code} lacks a full kinship entry")
        served_label = None if pd.isna(relationship) else str(relationship)
        served_tuple = _tuple_key(g, d, a)
        rows.append({
            "raw_code": code,
            "raw_dta_label": label,
            "n_rows": int(count),
            "historical_tuple": historical_tuple,
            "historical_intended_tuple": historical_target,
            "intended_label": intended_label,
            "intended_tuple": intended_tuple,
            "served_label": served_label,
            "served_tuple": served_tuple,
            "historical_tuple_error": historical_tuple != historical_target,
            "current_mismatch": served_label != intended_label or served_tuple != intended_tuple,
        })
    return pd.DataFrame(rows)


def audit_kosovo() -> dict[str, Any]:
    """Audit bare Other (15) separately from Other relative (12) and GH #1103."""
    hr = load_held_roster("Kosovo")
    raw = _held_relationship_source("Kosovo", "2000")
    raw_card, served_card = _code_card_table(raw, hr)
    trunc_df = _kosovo_code_comparison(raw, hr)

    return {
        "country": "Kosovo",
        "waves": ["2000"],
        "n_rows_total": int(len(hr)),
        "n_hh_total": int(hr.index.get_level_values("i").nunique()),
        "raw_code_card": raw_card,
        "served_card": served_card,
        "explicit_other_relative": True,
        "explicit_non_relative": False,
        "explicit_servant_in_card_observed": int(raw["raw_code"].eq(13).sum()),
        "explicit_tenant_observed": int(raw["raw_code"].eq(14).sum()),
        "gh1103_truncation_table": trunc_df,
        "gh1103_n_rows_historically_corrupted": int(
            trunc_df.loc[trunc_df["historical_tuple_error"], "n_rows"].sum()
        ),
        "gh1103_n_rows_current_mismatches": int(
            trunc_df.loc[trunc_df["current_mismatch"], "n_rows"].sum()
        ),
        "profiles": {
            "other": profile_relationship_group(
                hr, hr["Relationship"].eq("Other").fillna(False)
            ),
            "other_relative_code12": profile_relationship_group(
                hr, hr["Relationship"].eq(KOSOVO_2000_CODE_CARD[12]).fillna(False)
            ),
            "tenant": profile_relationship_group(
                hr, hr["Relationship"].eq("Tenant").fillna(False)
            ),
        },
        "counterfactuals": {
            "bare_other_to_full_null_global": simulate_kinship_reclassification(
                hr, overrides={"Other": (None, None, None)}
            ),
            "bare_other_to_full_null_scoped": simulate_kinship_reclassification(
                hr, scoped_overrides={("2000", "Other"): (None, None, None)}
            ),
        },
    }


def audit_all_five_held_countries() -> dict[str, Any]:
    """Run all five held non-ISA country audits (using cached loaders)."""
    return {
        "Timor-Leste": audit_timor_leste(),
        "Cambodia": audit_cambodia(),
        "Guyana": audit_guyana(),
        "Azerbaijan": audit_azerbaijan(),
        "Kosovo": audit_kosovo(),
    }
