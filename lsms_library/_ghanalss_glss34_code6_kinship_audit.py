"""Pre-ruling diagnostic & Comparable-view interaction audit for GhanaLSS GLSS3/4
relationship code 6 kinship (GH #1101).

Standalone read-only diagnostic module for the pre-ruling evidence requested by
GH #1101 on ``GhanaLSS`` GLSS3 (``1991-92``, 1,211 people) and GLSS4
(``1998-99``, 1,766 people) relationship code ``6`` (``Relative of head or
head's spouse``; 2,977 people total), across all seven GLSS waves
(``1987-88`` through ``2016-17``; 246,594 person rows).

**Zero-mutation / zero-cache-hash contract:** this module is intentionally NOT
imported by ``lsms_library/__init__.py``, ``country.py``, ``transformations.py``,
``local_tools.py``, or any ``GhanaLSS`` runtime builder / ``mapping.py``.
Served ``GhanaLSS`` outputs, ``CONTENTS.org``, ``categorical_mapping.org``,
``kinship.yml``, and all 22 ``GhanaLSS`` cache hashes remain unchanged pending
the maintainer's ruling on GH #1101 (`.coder/ledger/1101-ghanalss-glss34-code6-kinship.md`).

All held-data reads go through sanctioned framework helpers
(:class:`lsms_library.Country`, :func:`lsms_library.local_tools.get_dataframe`,
:func:`lsms_library.local_tools.df_from_orgfile`,
:func:`lsms_library.paths.countries_root`, and
:func:`lsms_library.country._categorical_key_column`; ``STANDING.md`` §4).
Pure analytical helpers operate on plain DataFrames so offline unit tests can
verify every `#797` finalize-order interaction and counterfactual policy option
without survey files.
"""
from __future__ import annotations

import re
import warnings
from collections.abc import Mapping
from typing import Any

import pandas as pd

from lsms_library.country import (
    _categorical_key_column,
    _expand_kinship,
    _load_kinship_map,
    _split_labels_arg,
)
from lsms_library.local_tools import df_from_orgfile, get_dataframe
from lsms_library.paths import countries_root

#: All seven GhanaLSS survey waves in chronological order.
GHANALSS_WAVES: tuple[str, ...] = (
    "1987-88",
    "1988-89",
    "1991-92",
    "1998-99",
    "2005-06",
    "2012-13",
    "2016-17",
)

#: Waves targeted directly by GH #1101 (GLSS3 and GLSS4 9-code roster).
TARGET_GLSS34_WAVES: tuple[str, ...] = ("1991-92", "1998-99")
TARGET_GLSS34_CODE: int = 6

#: GLSS1/2 waves whose printed questionnaire code 11 also says "head or spouse".
GLSS12_WAVES: tuple[str, ...] = ("1987-88", "1988-89")
GLSS12_OTHER_RELATIVE_CODE: int = 11

#: GLSS5-7 waves whose printed code 7 says "Other relative" (and code 5 is
#: "Parent/Parent-in-law") while GLSS6/7 manuals place wife's brother in code 7.
GLSS567_WAVES: tuple[str, ...] = ("2005-06", "2012-13", "2016-17")
GLSS567_OTHER_RELATIVE_CODE: int = 7
GLSS567_PARENT_CONFLATED_CODE: int = 5

#: Expected raw code 6 counts pinned by GH #1101.
EXPECTED_GLSS34_CODE6_COUNTS: dict[str, int] = {
    "1991-92": 1211,
    "1998-99": 1766,
}

#: Candidate Preferred/Comparable label that ALREADY resolves to [null, null, null]
#: in lsms_library/categorical_mapping/kinship.yml ("Other Relative Of Head Or Spouse")
#: with zero kinship.yml edits.
CANDIDATE_LABEL_EXISTING_KEY: str = "Other relative of head or spouse"

#: Candidate label variant named in GH #1101 discussion (not yet in kinship.yml;
#: requires adding "Other Relative (Head Or Spouse): [null, null, null]", 0 cache hashes).
CANDIDATE_LABEL_PAREN: str = "Other relative (head or spouse)"

#: Raw roster source metadata per wave.
ROSTER_SOURCES: dict[str, dict[str, Any]] = {
    "1987-88": {
        "round": "GLSS1",
        "file": "Data/Y01A.DAT",
        "var": "REL",
        "has_stata_labels": False,
        "format": "DAT/DCT",
        "code_count_form": 14,
        "decode_source": "GhanaLSS/_/categorical_mapping.org::relationship_glss1",
        "title_case_formatter": False,
        "doc_citation": (
            "1987-88/Documentation/questionnaire/GHA_1987_GLSS_Questionnaire_EN.pdf "
            "(Section 1 Part A, block 1A2, printed p. 28 / PDF p. 39)"
        ),
    },
    "1988-89": {
        "round": "GLSS2",
        "file": "Data/Y01A.DAT",
        "var": "REL",
        "has_stata_labels": False,
        "format": "DAT/DCT",
        "code_count_form": 14,
        "decode_source": "GhanaLSS/_/categorical_mapping.org::relationship_glss1",
        "title_case_formatter": False,
        "doc_citation": (
            "1988-89/Documentation/questionnaire/GHA_1988_GLSS_Household_Questionnaire_EN.pdf "
            "(Section 1 Part A, block 1A2, printed p. 28 / PDF p. 39)"
        ),
    },
    "1991-92": {
        "round": "GLSS3",
        "file": "Data/S1.DTA",
        "var": "rel",
        "has_stata_labels": False,
        "format": "DTA (unlabelled)",
        "code_count_form": 9,
        "decode_source": "GhanaLSS/1991-92/_/categorical_mapping.org::relationship",
        "title_case_formatter": False,
        "doc_citation": (
            "1991-92/Documentation/pdf/G3QPartA.pdf & "
            "GHA_1991_GLSS_Household_Questionnaire_EN.pdf "
            "(Section 1 col. 3, printed p. 1.2 / PDF p. 8)"
        ),
    },
    "1998-99": {
        "round": "GLSS4",
        "file": "Data/SEC1.DTA",
        "var": "rel",
        "has_stata_labels": False,
        "format": "DTA (unlabelled)",
        "code_count_form": 9,
        "decode_source": "GhanaLSS/1998-99/_/categorical_mapping.org::relationship",
        "title_case_formatter": False,
        "doc_citation": (
            "1998-99/Documentation/questionnaire/GHA_1998_GLSS_Household_Questionnaire_EN.pdf "
            "(Section 1 col. 3, printed p. 1.2 / PDF p. 7); "
            "GHA_1998_GLSS_Data_User_Guide_EN.pdf (PDF pp. 31-32)"
        ),
    },
    "2005-06": {
        "round": "GLSS5",
        "file": "Data/parta/sec1.dta",
        "var": "s1q3",
        "has_stata_labels": True,
        "format": "DTA (labelled)",
        "code_count_form": 10,
        "decode_source": "embedded Stata value labels + 2005-06/_/mapping.py::Relationship (.title())",
        "title_case_formatter": True,
        "doc_citation": (
            "2005-06/Documentation/G5QPartA.pdf "
            "(Section 1 Q3, printed p. 1.2 / PDF p. 8; listing prompt p. 1.1 / PDF p. 7)"
        ),
    },
    "2012-13": {
        "round": "GLSS6",
        "file": "Data/PARTA/SEC1.dta",
        "var": "s1q3",
        "has_stata_labels": True,
        "format": "DTA (labelled)",
        "code_count_form": 11,
        "decode_source": "embedded Stata value labels + GhanaLSS/_/ghanalss.py::Relationship (.title())",
        "title_case_formatter": True,
        "doc_citation": (
            "2012-13/Documentation/QUESTIONNAIRES/GLSS6 Part A Questionnaire.pdf "
            "(Section 1 Q3, printed p. 1.1 / PDF p. 7); "
            "MANUALS/GLSS6 INTERVIEWERS MANUAL.pdf (printed p. 25 / PDF p. 30)"
        ),
    },
    "2016-17": {
        "round": "GLSS7",
        "file": "Data/g7sec1.dta",
        "var": "s1q3",
        "has_stata_labels": True,
        "format": "DTA (labelled)",
        "code_count_form": 12,
        "decode_source": "embedded Stata value labels + GhanaLSS/_/ghanalss.py::Relationship (.title())",
        "title_case_formatter": True,
        "doc_citation": (
            "2016-17/Documentation/GLSS7_MODULE A_30_9_16_for print.docx (Section 1 Q3); "
            "GLSS7 Final Manual.docx (Section 1 Question 3)"
        ),
    },
}

#: Verbatim printed questionnaire code lists across all seven GLSS rounds.
WAVE_QUESTIONNAIRE_CODE_LISTS: dict[str, dict[int, str]] = {
    "1987-88": {
        1: "HEAD",
        2: "WIFE OR HUSBAND",
        3: "SON/DAUGHTER",
        4: "GRANDCHILD",
        5: "FATHER OR MOTHER",
        6: "SISTER OR BROTHER",
        7: "NIECE OR NEPHEW",
        8: "SON/DAUGHTER-IN-LAW",
        9: "BROTHER/SISTER-IN-LAW",
        10: "FATHER/MOTHER-IN-LAW",
        11: "OTHER RELATIVE OF HEAD OR OF HIS/HER SPOUSE",
        12: "SERVANT OR SERVANT'S RELATIVE",
        13: "TENANT OR TENANT'S RELATIVE",
        14: "OTHERS NOT RELATED TO HEAD OR HEAD'S SPOUSE",
    },
    "1988-89": {
        1: "HEAD",
        2: "WIFE OR HUSBAND",
        3: "SON/DAUGHTER",
        4: "GRANDCHILD",
        5: "FATHER OR MOTHER",
        6: "SISTER OR BROTHER",
        7: "NIECE OR NEPHEW",
        8: "SON/DAUGHTER-IN-LAW",
        9: "BROTHER/SISTER-IN-LAW",
        10: "FATHER/MOTHER-IN-LAW",
        11: "OTHER RELATIVE OF HEAD OR OF HIS/HER SPOUSE",
        12: "SERVANT OR SERVANT'S RELATIVE",
        13: "TENANT OR TENANT'S RELATIVE",
        14: "OTHERS NOT RELATED TO HEAD OR HEAD'S SPOUSE",
    },
    "1991-92": {
        1: "Head",
        2: "Wife/husband",
        3: "Son/daughter",
        4: "Grandchild",
        5: "Father/mother",
        6: "Relative of head or head's spouse",
        7: "Servant and his/her relative",
        8: "Tenant and his/her relative",
        9: "Other not related to head or head's spouse",
    },
    "1998-99": {
        1: "Head",
        2: "Wife/husband",
        3: "Son/daughter",
        4: "Grandchild",
        5: "Father/mother",
        6: "Relative of head or head's spouse",
        7: "Servant and his/her relative",
        8: "Tenant and his/her relative",
        9: "Other not related to head or head's spouse",
    },
    "2005-06": {
        1: "Head",
        2: "Spouse (Wife/husband)",
        3: "Child (Son/daughter)",
        4: "Grandchild",
        5: "Parent/Parent-in-law",
        6: "Son/Daughter-in-law",
        7: "Other relative",
        8: "Adopted/Foster/Step child",
        9: "Househelp",
        10: "Non-relative",
    },
    "2012-13": {
        1: "Head",
        2: "Spouse (Wife/Husband)",
        3: "Child (Son/daughter)",
        4: "Grandchild",
        5: "Parent/Parent-in-law",
        6: "Son/Daughter-in-law",
        7: "Other relative",
        8: "Adopted/Foster/step child",
        9: "Househelp",
        10: "Non-relative",
        11: "Other(specify)",
    },
    "2016-17": {
        1: "Head",
        2: "Spouse (Wife/Husband)",
        3: "Child (Son/daughter)",
        4: "Grandchild",
        5: "Parent/Parent-in-law",
        6: "Son/Daughter-in-law",
        7: "Other relative",
        8: "Adopted/Foster/step child",
        9: "House help (other relative)",
        10: "House help (Non-relative)",
        11: "Non-relative",
        12: "Other(specify)",
    },
}

#: Verbatim GLSS6/7 Interviewer Manual instruction proving code 07 ("Other relative")
#: operationally includes affinal relatives (wife's brother = head's brother-in-law).
GLSS67_MANUAL_INLAW_EXCERPT: str = (
    "For example, if the respondent is the wife of the head of the household and "
    "she says that Nab is her brother, then Nab should be coded as OTHER RELATIVE "
    "not BROTHER OR SISTER, because Nab is a brother-in-law of the head of the "
    "household."
)

#: Scenario identifiers supported by :func:`simulate_policy_scenarios`.
SCENARIO_NAMES: tuple[str, ...] = (
    "baseline",
    "option_a_glss34_preferred_only",
    "option_b_glss34_preferred_and_honest_comparable",
    "option_c_glss1234_preferred_and_honest_comparable",
    "option_d_all_waves_other_relative_null_affinity",
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Pure offline analytical helpers (zero microdata / zero disk IO required)
# ---------------------------------------------------------------------------


def build_relationship_replace_dict(
    mapping_table: pd.DataFrame,
    *,
    variant: str = "Preferred",
) -> dict[str, str]:
    """Build ``key -> target_label`` dict from a ``#+name: relationship`` table.

    Uses :func:`lsms_library.country._categorical_key_column` (GH #928) so
    declared ``#+key:`` metadata and column exclusion match
    :meth:`Country._apply_categorical_mappings` verbatim.
    """
    if "Preferred Label" not in mapping_table.columns:
        return {}
    candidate = f"{variant} Label"
    if candidate in mapping_table.columns:
        target = candidate
    elif variant in mapping_table.columns:
        target = variant
    else:
        raise KeyError(
            f"Label variant {variant!r} not found in relationship table "
            f"(columns: {list(mapping_table.columns)})"
        )
    key_col = _categorical_key_column(mapping_table, exclude=(target,))
    if key_col is None:
        raise KeyError(
            f"No key column remaining in relationship table once 'Preferred Label' "
            f"and {target!r} are excluded (columns: {list(mapping_table.columns)})"
        )
    valid = mapping_table.dropna(subset=[key_col])
    return {
        str(k).strip(): str(v).strip()
        for k, v in zip(valid[key_col], valid[target])
        if pd.notna(v) and str(v).strip() != ""
    }


def _apply_relationship_mapping_table(
    df: pd.DataFrame,
    mapping_table: pd.DataFrame,
    *,
    variant: str = "Preferred",
) -> pd.DataFrame:
    """Apply ``mapping_table`` to ``df['Relationship']`` with Preferred fallback."""
    out = df.copy()
    stripped = out["Relationship"].astype("string").str.strip()
    pref_dict = build_relationship_replace_dict(mapping_table, variant="Preferred")
    preferred_vals = stripped.replace(pref_dict)
    if variant.removesuffix(" Label") == "Preferred":
        out["Relationship"] = preferred_vals
        return out
    var_dict = build_relationship_replace_dict(mapping_table, variant=variant)
    mapped = stripped.replace(var_dict)
    # Mirror _keep_preferred_where_label_missing: fall back to Preferred where blank/NA.
    missing = mapped.isna() | mapped.astype("string").str.strip().eq("")
    out["Relationship"] = mapped.where(~missing, preferred_vals)
    return out


def expand_kinship_with_overrides(
    df: pd.DataFrame,
    *,
    extra_kinship: Mapping[str, tuple[int | None, int | None, str | None]] | None = None,
    roster_country: str | None = None,
) -> pd.DataFrame:
    """Expand ``Relationship`` -> ``(Generation, Distance, Affinity)``.

    Reuses :func:`lsms_library.country._expand_kinship` directly when
    ``extra_kinship`` is empty.  When ``extra_kinship`` supplies hypothetical
    pre-ruling keys not yet in ``kinship.yml``, applies the identical
    ``.strip().title()`` -> raw-stripped lookup over the union map.
    """
    if not extra_kinship:
        return _expand_kinship(df, roster_country=roster_country)

    kinship = dict(_load_kinship_map())
    kinship.update({str(k): tuple(v) for k, v in extra_kinship.items()})

    out = df.copy()
    rel_str = out["Relationship"].astype("string")
    stripped = rel_str.str.strip()
    titled = stripped.str.title()
    mapped = titled.map(kinship).fillna(stripped.map(kinship))

    def _comp(series: pd.Series, idx: int) -> pd.Series:
        return series.map(lambda x: x[idx] if isinstance(x, (list, tuple)) else pd.NA)

    out["Generation"] = pd.array(_comp(mapped, 0), dtype=pd.Int64Dtype())
    out["Distance"] = pd.array(_comp(mapped, 1), dtype=pd.Int64Dtype())
    out["Affinity"] = pd.array(_comp(mapped, 2), dtype=pd.StringDtype())
    out["Relationship"] = pd.array(rel_str, dtype=pd.StringDtype())

    unknown_mask = mapped.isna() & rel_str.notna() & stripped.ne("")
    unknown = set(stripped[unknown_mask].dropna().unique().tolist())
    if unknown:
        warnings.warn(
            f"Unknown relationship labels (add to kinship.yml): {sorted(unknown)}",
            stacklevel=2,
        )
    return out


def simulate_finalize_kinship(
    raw_df: pd.DataFrame,
    mapping_table: pd.DataFrame,
    *,
    labels: str | dict[str, str] | None = None,
    extra_kinship: Mapping[str, tuple[int | None, int | None, str | None]] | None = None,
    roster_country: str | None = None,
) -> pd.DataFrame:
    """Simulate the exact post-GH #797 finalize order on a pre-finalize roster.

    1. Route ``labels`` through :func:`lsms_library.country._split_labels_arg`
       (proving scalar ``labels='Comparable'`` targets ``j`` only, while
       ``labels={'Relationship': 'Comparable'}`` selects ``Comparable Label``).
    2. Apply ``mapping_table`` to ``Relationship`` FIRST.
    3. Run kinship expansion SECOND on the post-mapping ``Relationship`` values.
    """
    _j_labels, mapping_labels = _split_labels_arg(labels)
    variant = "Preferred"
    if mapping_labels:
        for k, v in mapping_labels.items():
            if k.lower() == "relationship":
                variant = v
                break
    mapped = _apply_relationship_mapping_table(raw_df, mapping_table, variant=variant)
    return expand_kinship_with_overrides(
        mapped,
        extra_kinship=extra_kinship,
        roster_country=roster_country,
    )


def build_scenario_inputs(
    raw_roster: pd.DataFrame,
    mapping_table: pd.DataFrame,
    *,
    scenario: str,
    candidate_label: str = CANDIDATE_LABEL_EXISTING_KEY,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build counterfactual ``(raw_roster, mapping_table)`` for a policy option.

    Parameters
    ----------
    raw_roster : DataFrame
        Pre-finalize roster with index level ``'t'`` (or column ``'t'``) and
        ``'Relationship'`` holding wave-decoded labels (before country mapping).
    mapping_table : DataFrame
        Country ``#+name: relationship`` table with ``Preferred Label`` and
        ``Comparable Label`` columns.
    scenario : str
        One of :data:`SCENARIO_NAMES`.
    candidate_label : str
        Target label for mixed head-or-spouse relatives.
    """
    if scenario not in SCENARIO_NAMES:
        raise ValueError(f"Unknown scenario {scenario!r}; expected one of {SCENARIO_NAMES}")

    roster = raw_roster.copy()
    tbl = mapping_table.copy()
    key_col = _categorical_key_column(tbl)
    if key_col is None:
        raise KeyError("mapping_table has no resolvable key column")

    if scenario == "baseline":
        return roster, tbl

    t_vals = (
        roster.index.get_level_values("t").astype(str)
        if "t" in roster.index.names
        else roster["t"].astype(str)
    )
    rel_stripped = roster["Relationship"].astype("string").str.strip()

    def _upsert_row(df_tbl: pd.DataFrame, orig: str, pref: str, comp: str) -> pd.DataFrame:
        mask = df_tbl[key_col].astype(str).str.strip() == orig
        if mask.any():
            df_tbl.loc[mask, "Preferred Label"] = pref
            df_tbl.loc[mask, "Comparable Label"] = comp
            return df_tbl
        new_row = {key_col: orig, "Preferred Label": pref, "Comparable Label": comp}
        return pd.concat([df_tbl, pd.DataFrame([new_row])], ignore_index=True)

    if scenario == "option_a_glss34_preferred_only":
        # Re-decode GLSS3/4 code 6 ('Other relative' in 1991-92/1998-99) to
        # candidate_label; map it back to 'Other relative' in Comparable Label.
        mask = t_vals.isin(TARGET_GLSS34_WAVES) & rel_stripped.eq("Other relative")
        roster.loc[mask, "Relationship"] = candidate_label
        tbl = _upsert_row(tbl, candidate_label, candidate_label, "Other relative")
        return roster, tbl

    if scenario == "option_b_glss34_preferred_and_honest_comparable":
        # Re-decode GLSS3/4 code 6 to candidate_label, AND make Comparable Label
        # for the coarse relative bucket candidate_label across all 7 waves.
        mask = t_vals.isin(TARGET_GLSS34_WAVES) & rel_stripped.eq("Other relative")
        roster.loc[mask, "Relationship"] = candidate_label
        comp_other = tbl["Comparable Label"].astype(str).str.strip() == "Other relative"
        tbl.loc[comp_other, "Comparable Label"] = candidate_label
        # Identity row for raw 'Other relative' (GLSS1/2) so Comparable maps it too.
        tbl = _upsert_row(tbl, "Other relative", "Other relative", candidate_label)
        tbl = _upsert_row(tbl, candidate_label, candidate_label, candidate_label)
        return roster, tbl

    if scenario == "option_c_glss1234_preferred_and_honest_comparable":
        # Re-decode BOTH GLSS1/2 code 11 and GLSS3/4 code 6 (all four waves
        # whose printed code label explicitly says "head or spouse") to
        # candidate_label, AND make Comparable Label honest across all 7 waves.
        waves_1234 = GLSS12_WAVES + TARGET_GLSS34_WAVES
        mask = t_vals.isin(waves_1234) & rel_stripped.eq("Other relative")
        roster.loc[mask, "Relationship"] = candidate_label
        comp_other = tbl["Comparable Label"].astype(str).str.strip() == "Other relative"
        tbl.loc[comp_other, "Comparable Label"] = candidate_label
        tbl = _upsert_row(tbl, candidate_label, candidate_label, candidate_label)
        return roster, tbl

    # option_d_all_waves_other_relative_null_affinity:
    # All 7 waves' "Other relative" (GLSS1/2 code 11 + GLSS3/4 code 6 + GLSS5-7
    # code 7 where GLSS6/7 manuals instruct coding wife's brother as code 7)
    # mapped to candidate_label in both Preferred and Comparable.
    mask_1234 = t_vals.isin(GLSS12_WAVES + TARGET_GLSS34_WAVES) & rel_stripped.eq("Other relative")
    roster.loc[mask_1234, "Relationship"] = candidate_label
    comp_other = tbl["Comparable Label"].astype(str).str.strip() == "Other relative"
    tbl.loc[comp_other, "Comparable Label"] = candidate_label
    pref_other = tbl["Preferred Label"].astype(str).str.strip() == "Other relative"
    tbl.loc[pref_other, "Preferred Label"] = candidate_label
    tbl = _upsert_row(tbl, "Other relative", candidate_label, candidate_label)
    tbl = _upsert_row(tbl, candidate_label, candidate_label, candidate_label)
    return roster, tbl


def summarize_kinship_by_wave(
    df: pd.DataFrame,
    *,
    candidate_label: str = CANDIDATE_LABEL_EXISTING_KEY,
) -> pd.DataFrame:
    """Summarize relationship label and kinship component counts per wave."""
    t_vals = (
        df.index.get_level_values("t").astype(str)
        if "t" in df.index.names
        else df["t"].astype(str)
    )
    work = pd.DataFrame(
        {
            "t": pd.Series(t_vals).reset_index(drop=True),
            "Relationship": df["Relationship"].astype("string").reset_index(drop=True),
            "Generation": df["Generation"].reset_index(drop=True),
            "Distance": df["Distance"].reset_index(drop=True),
            "Affinity": df["Affinity"].astype("string").reset_index(drop=True),
        }
    )
    rows: list[dict[str, Any]] = []
    for wave, grp in work.groupby("t", sort=True):
        aff = grp["Affinity"]
        rows.append(
            {
                "t": str(wave),
                "n_rows": int(len(grp)),
                "n_other_relative": int(grp["Relationship"].eq("Other relative").fillna(False).sum()),
                "n_candidate_label": int(grp["Relationship"].eq(candidate_label).fillna(False).sum()),
                "n_gen_na": int(grp["Generation"].isna().sum()),
                "n_dist_na": int(grp["Distance"].isna().sum()),
                "n_aff_na": int(aff.isna().sum()),
                "n_aff_consanguineal": int(aff.eq("consanguineal").fillna(False).sum()),
                "n_aff_affinal": int(aff.eq("affinal").fillna(False).sum()),
                "n_aff_unrelated": int(aff.eq("unrelated").fillna(False).sum()),
                "n_aff_servant": int(aff.eq("servant").fillna(False).sum()),
                "n_aff_guest": int(aff.eq("guest").fillna(False).sum()),
            }
        )
    return pd.DataFrame(rows)


def compute_scenario_diffs(
    baseline_df: pd.DataFrame,
    scenario_df: pd.DataFrame,
) -> pd.DataFrame:
    """Compute per-wave elementwise diffs between two finalized roster frames."""
    if len(baseline_df) != len(scenario_df):
        raise ValueError(
            f"Frame lengths differ: baseline={len(baseline_df)}, scenario={len(scenario_df)}"
        )
    t_vals = (
        baseline_df.index.get_level_values("t").astype(str)
        if "t" in baseline_df.index.names
        else baseline_df["t"].astype(str)
    )
    b_rel = baseline_df["Relationship"].astype("string").reset_index(drop=True)
    s_rel = scenario_df["Relationship"].astype("string").reset_index(drop=True)
    b_gen = baseline_df["Generation"].reset_index(drop=True)
    s_gen = scenario_df["Generation"].reset_index(drop=True)
    b_dist = baseline_df["Distance"].reset_index(drop=True)
    s_dist = scenario_df["Distance"].reset_index(drop=True)
    b_aff = baseline_df["Affinity"].astype("string").reset_index(drop=True)
    s_aff = scenario_df["Affinity"].astype("string").reset_index(drop=True)

    def _neq(a: pd.Series, b: pd.Series) -> pd.Series:
        both_na = a.isna() & b.isna()
        same_val = a.eq(b).fillna(False)
        return ~(both_na | same_val)

    diff = pd.DataFrame(
        {
            "t": pd.Series(t_vals).reset_index(drop=True),
            "rel_changed": _neq(b_rel, s_rel),
            "gen_changed": _neq(b_gen, s_gen),
            "dist_changed": _neq(b_dist, s_dist),
            "aff_changed": _neq(b_aff, s_aff),
            "aff_to_na": b_aff.notna() & s_aff.isna(),
            "aff_from_na": b_aff.isna() & s_aff.notna(),
        }
    )
    out = (
        diff.groupby("t", sort=True)
        .agg(
            n_rows=("rel_changed", "size"),
            n_rel_changed=("rel_changed", "sum"),
            n_gen_changed=("gen_changed", "sum"),
            n_dist_changed=("dist_changed", "sum"),
            n_aff_changed=("aff_changed", "sum"),
            n_aff_to_na=("aff_to_na", "sum"),
            n_aff_from_na=("aff_from_na", "sum"),
        )
        .reset_index()
    )
    for col in (
        "n_rows",
        "n_rel_changed",
        "n_gen_changed",
        "n_dist_changed",
        "n_aff_changed",
        "n_aff_to_na",
        "n_aff_from_na",
    ):
        out[col] = out[col].astype(int)
    return out


def audit_comparable_affinity_reclassifications(
    pref_df: pd.DataFrame,
    comp_df: pd.DataFrame,
) -> pd.DataFrame:
    """Tabulate every row whose ``Affinity`` changes from Preferred to Comparable."""
    t_vals = (
        pref_df.index.get_level_values("t").astype(str)
        if "t" in pref_df.index.names
        else pref_df["t"].astype(str)
    )
    b_aff = pref_df["Affinity"].astype("string").reset_index(drop=True)
    c_aff = comp_df["Affinity"].astype("string").reset_index(drop=True)
    both_na = b_aff.isna() & c_aff.isna()
    same = b_aff.eq(c_aff).fillna(False)
    changed = ~(both_na | same)
    if not bool(changed.any()):
        return pd.DataFrame(
            columns=[
                "t",
                "preferred_relationship",
                "comparable_relationship",
                "preferred_affinity",
                "comparable_affinity",
                "n",
            ]
        )
    rec = pd.DataFrame(
        {
            "t": pd.Series(t_vals).reset_index(drop=True)[changed],
            "preferred_relationship": pref_df["Relationship"].astype("string").reset_index(drop=True)[changed],
            "comparable_relationship": comp_df["Relationship"].astype("string").reset_index(drop=True)[changed],
            "preferred_affinity": b_aff[changed].fillna("<NA>"),
            "comparable_affinity": c_aff[changed].fillna("<NA>"),
        }
    )
    return (
        rec.groupby(
            [
                "t",
                "preferred_relationship",
                "comparable_relationship",
                "preferred_affinity",
                "comparable_affinity",
            ],
            sort=True,
        )
        .size()
        .reset_index(name="n")
    )


def simulate_policy_scenarios(
    raw_roster: pd.DataFrame,
    mapping_table: pd.DataFrame,
    *,
    candidate_label: str = CANDIDATE_LABEL_EXISTING_KEY,
    extra_kinship: Mapping[str, tuple[int | None, int | None, str | None]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Run all five policy scenarios across Preferred and Comparable views."""
    results: dict[str, dict[str, Any]] = {}
    base_pref: pd.DataFrame | None = None
    base_comp: pd.DataFrame | None = None

    for scenario in SCENARIO_NAMES:
        sc_raw, sc_tbl = build_scenario_inputs(
            raw_roster,
            mapping_table,
            scenario=scenario,
            candidate_label=candidate_label,
        )
        with warnings.catch_warnings():
            warnings.simplefilter("error", UserWarning)
            pref = simulate_finalize_kinship(
                sc_raw, sc_tbl, labels=None, extra_kinship=extra_kinship
            )
            comp = simulate_finalize_kinship(
                sc_raw,
                sc_tbl,
                labels={"Relationship": "Comparable"},
                extra_kinship=extra_kinship,
            )
        if scenario == "baseline":
            base_pref = pref
            base_comp = comp
        assert base_pref is not None and base_comp is not None
        results[scenario] = {
            "preferred_summary": summarize_kinship_by_wave(pref, candidate_label=candidate_label),
            "comparable_summary": summarize_kinship_by_wave(comp, candidate_label=candidate_label),
            "preferred_diff_vs_baseline": compute_scenario_diffs(base_pref, pref),
            "comparable_diff_vs_baseline": compute_scenario_diffs(base_comp, comp),
            "comparable_affinity_reclassifications": audit_comparable_affinity_reclassifications(
                pref, comp
            ),
            "preferred_total_aff_na": int(pref["Affinity"].isna().sum()),
            "comparable_total_aff_na": int(comp["Affinity"].isna().sum()),
        }
    return results


# ---------------------------------------------------------------------------
# Held-data GhanaLSS diagnostic functions (sanctioned IO only)
# ---------------------------------------------------------------------------


def _load_wave_code_label_map(wave: str) -> dict[int, str]:
    """Read the org code-label map for waves whose raw files carry bare codes."""
    root = countries_root() / "GhanaLSS"
    if wave in GLSS12_WAVES:
        org_path = root / "_" / "categorical_mapping.org"
        tbl = df_from_orgfile(org_path, name="relationship_glss1", to_numeric=False)
    elif wave in TARGET_GLSS34_WAVES:
        org_path = root / wave / "_" / "categorical_mapping.org"
        tbl = df_from_orgfile(org_path, name="relationship", to_numeric=False)
    else:
        return {}
    return {
        int(str(c).strip()): str(lbl).strip()
        for c, lbl in zip(tbl["Code"], tbl["Label"])
        if pd.notna(c) and str(c).strip() != ""
    }


def audit_raw_wave_relationship_codes() -> pd.DataFrame:
    """Audit raw relationship codes, .dta labels, decoded labels, and counts
    across all seven held ``GhanaLSS`` waves via :func:`get_dataframe`.
    """
    root = countries_root() / "GhanaLSS"
    records: list[dict[str, Any]] = []

    for wave in GHANALSS_WAVES:
        meta = ROSTER_SOURCES[wave]
        path = str(root / wave / meta["file"])
        var = meta["var"]
        is_dta = path.lower().endswith(".dta")
        kw = {"columns": [var]} if is_dta else {}
        raw_df = get_dataframe(path, convert_categoricals=False, **kw)
        cat_df = get_dataframe(path, convert_categoricals=True, **kw)

        codes = pd.to_numeric(raw_df[var], errors="coerce").astype("Int64")
        cat_vals = cat_df[var].astype("object")
        code_map = _load_wave_code_label_map(wave)
        form_map = WAVE_QUESTIONNAIRE_CODE_LISTS[wave]

        # Verify embedded Stata value-label presence empirically.
        has_embedded_labels = bool(
            cat_vals.dropna().map(lambda v: isinstance(v, str) and not v.strip().replace(".", "", 1).isdigit()).any()
        )

        paired = (
            pd.DataFrame({"code": codes, "dta_label": cat_vals})
            .value_counts(dropna=False)
            .reset_index(name="n")
        )
        for _, row in paired.sort_values("code", na_position="last").iterrows():
            code_int = int(row["code"]) if pd.notna(row["code"]) else None
            raw_cat = row["dta_label"]
            dta_label_str = str(raw_cat) if (has_embedded_labels and pd.notna(raw_cat)) else None
            if has_embedded_labels:
                decoded = str(raw_cat).title() if (meta["title_case_formatter"] and pd.notna(raw_cat)) else dta_label_str
            else:
                decoded = code_map.get(code_int) if code_int is not None else None
            records.append(
                {
                    "t": wave,
                    "round": meta["round"],
                    "source_file": meta["file"],
                    "variable": var,
                    "has_embedded_stata_labels": has_embedded_labels,
                    "code": code_int,
                    "dta_value_label": dta_label_str,
                    "decoded_wave_label": decoded,
                    "questionnaire_wording": form_map.get(code_int) if code_int is not None else None,
                    "n": int(row["n"]),
                }
            )
    return pd.DataFrame(records)


def load_pre_finalize_roster_from_sources() -> pd.DataFrame:
    """Reconstruct the 246,594-row pre-finalize ``(t, row_seq, Relationship)``
    frame directly from the seven held raw roster sources using sanctioned IO.

    Contains no household identifiers (only wave ``t`` and synthetic sequential
    row index ``row_seq``).
    """
    root = countries_root() / "GhanaLSS"
    parts: list[pd.DataFrame] = []

    for wave in GHANALSS_WAVES:
        meta = ROSTER_SOURCES[wave]
        path = str(root / wave / meta["file"])
        var = meta["var"]
        is_dta = path.lower().endswith(".dta")
        kw = {"columns": [var]} if is_dta else {}
        if meta["has_stata_labels"]:
            cat_df = get_dataframe(path, convert_categoricals=True, **kw)
            rel = cat_df[var].astype("string").str.title()
        else:
            raw_df = get_dataframe(path, convert_categoricals=False, **kw)
            code_map = _load_wave_code_label_map(wave)
            codes = pd.to_numeric(raw_df[var], errors="coerce").astype("Int64")
            rel = codes.map(lambda c: code_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA).astype("string")

        idx = pd.MultiIndex.from_arrays(
            [[wave] * len(rel), range(len(rel))],
            names=["t", "row_seq"],
        )
        parts.append(pd.DataFrame({"Relationship": rel.to_numpy()}, index=idx))

    return pd.concat(parts)


def audit_cache_hash_cost() -> dict[str, Any]:
    """Measure deterministic ``GhanaLSS`` cache hashes and candidate-edit blast radius.

    Never mutates any file on disk and never hardcodes expected digests.
    """
    import lsms_library as ll

    gh = ll.Country("GhanaLSS")
    waves = list(gh.waves)
    tables = sorted(gh.data_scheme)

    hashes_pass1: dict[str, str] = {}
    hashes_pass2: dict[str, str] = {}
    tables_with_glss34_wave_hash: list[str] = []

    for tbl in tables:
        h1 = gh._table_cache_hash(tbl, waves)
        h2 = gh._table_cache_hash(tbl, waves)
        if h1 is None or h2 is None or h1 != h2 or not _HEX64_RE.match(h1):
            raise AssertionError(f"Non-deterministic or malformed cache hash for {tbl}: {h1!r} vs {h2!r}")
        hashes_pass1[tbl] = h1
        hashes_pass2[tbl] = h2
        has_34 = any(gh[w]._input_hash(tbl) is not None for w in TARGET_GLSS34_WAVES)
        if has_34:
            tables_with_glss34_wave_hash.append(tbl)

    return {
        "n_tables": len(tables),
        "deterministic": hashes_pass1 == hashes_pass2,
        "all_hex64": all(bool(_HEX64_RE.match(h)) for h in hashes_pass1.values()),
        "n_tables_with_glss34_wave_hash": len(tables_with_glss34_wave_hash),
        "tables_with_glss34_wave_hash": tables_with_glss34_wave_hash,
        "table_hashes": hashes_pass1,
        "edit_blast_radius": {
            "wave_categorical_mapping_1991_1998_only": (
                f"{len(tables_with_glss34_wave_hash)}/{len(tables)} GhanaLSS country tables "
                "(Wave._input_hash folds all wave _/*.org except CONTENTS.org)"
            ),
            "country_categorical_mapping_org": (
                f"{len(tables)}/{len(tables)} GhanaLSS country tables "
                "(Country._own_table_cache_hash folds GhanaLSS/_/categorical_mapping.org)"
            ),
            "kinship_yml_only": (
                "0 GhanaLSS tables (read-path only; _expand_kinship runs in _finalize_result)"
            ),
            "expand_kinship_wave_scoped_override": (
                "0 GhanaLSS tables (read-path only; GH #1102 pattern, but leaves Relationship string unchanged)"
            ),
            "this_diagnostic_module": "0 GhanaLSS tables (unimported; 0 config edits)",
        },
    }


def audit_ghanalss_glss34_code6_kinship(
    *,
    candidate_label: str = CANDIDATE_LABEL_EXISTING_KEY,
    extra_kinship: Mapping[str, tuple[int | None, int | None, str | None]] | None = None,
) -> dict[str, Any]:
    """Run the full read-only 7-wave GhanaLSS GH #1101 diagnostic audit."""
    import lsms_library as ll

    gh = ll.Country("GhanaLSS")
    raw_codes = audit_raw_wave_relationship_codes()

    # Served views through the public Country API.
    served_pref = gh.household_roster()
    served_scalar_comparable = gh.household_roster(labels="Comparable")
    served_dict_comparable = gh.household_roster(labels={"Relationship": "Comparable"})

    scalar_equals_preferred = bool(
        served_scalar_comparable["Relationship"].equals(served_pref["Relationship"])
        and served_scalar_comparable["Affinity"].equals(served_pref["Affinity"])
    )

    # Reconstruct pre-finalize roster from sanctioned raw sources & verify parity.
    raw_roster = load_pre_finalize_roster_from_sources()
    rel_table = gh.categorical_mapping["relationship"]
    scenarios = simulate_policy_scenarios(
        raw_roster,
        rel_table,
        candidate_label=candidate_label,
        extra_kinship=extra_kinship,
    )

    served_pref_summary = summarize_kinship_by_wave(served_pref, candidate_label=candidate_label)
    served_comp_summary = summarize_kinship_by_wave(served_dict_comparable, candidate_label=candidate_label)
    parity_pref = bool(served_pref_summary.equals(scenarios["baseline"]["preferred_summary"]))
    parity_comp = bool(served_comp_summary.equals(scenarios["baseline"]["comparable_summary"]))

    cache_cost = audit_cache_hash_cost()

    # Extract key pinned counts.
    glss34_code6 = raw_codes.loc[
        raw_codes["t"].isin(TARGET_GLSS34_WAVES) & raw_codes["code"].eq(TARGET_GLSS34_CODE)
    ].set_index("t")["n"].to_dict()
    glss12_code11 = raw_codes.loc[
        raw_codes["t"].isin(GLSS12_WAVES) & raw_codes["code"].eq(GLSS12_OTHER_RELATIVE_CODE)
    ].set_index("t")["n"].to_dict()
    glss567_code7 = raw_codes.loc[
        raw_codes["t"].isin(GLSS567_WAVES) & raw_codes["code"].eq(GLSS567_OTHER_RELATIVE_CODE)
    ].set_index("t")["n"].to_dict()
    glss567_code5 = raw_codes.loc[
        raw_codes["t"].isin(GLSS567_WAVES) & raw_codes["code"].eq(GLSS567_PARENT_CONFLATED_CODE)
    ].set_index("t")["n"].to_dict()

    return {
        "raw_wave_codes": raw_codes,
        "glss34_code6_counts": {str(k): int(v) for k, v in glss34_code6.items()},
        "glss34_code6_total": int(sum(glss34_code6.values())),
        "glss12_code11_counts": {str(k): int(v) for k, v in glss12_code11.items()},
        "glss12_code11_total": int(sum(glss12_code11.values())),
        "glss567_code7_counts": {str(k): int(v) for k, v in glss567_code7.items()},
        "glss567_code7_total": int(sum(glss567_code7.values())),
        "glss567_code5_counts": {str(k): int(v) for k, v in glss567_code5.items()},
        "glss567_code5_total": int(sum(glss567_code5.values())),
        "served_row_count": int(len(served_pref)),
        "scalar_labels_comparable_equals_preferred": scalar_equals_preferred,
        "served_preferred_summary": served_pref_summary,
        "served_comparable_summary": served_comp_summary,
        "baseline_simulation_parity_preferred": parity_pref,
        "baseline_simulation_parity_comparable": parity_comp,
        "scenarios": scenarios,
        "cache_hash_cost": cache_cost,
    }
