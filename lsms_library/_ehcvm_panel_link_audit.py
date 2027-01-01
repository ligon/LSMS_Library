"""Read-only EHCVM household linkage diagnostics (GH #2425).

The country reports compare raw rosters with registered links, or describe
candidate selection in Côte d'Ivoire. Only validate_registered_panels scores
predictions against known destinations. The references are the library's
decisions, some informed by rosters. Neither agreement with those decisions
nor selection under a cluster shuffle establishes household identity.

The exported reports require the reviewed source projections and paired
crosswalks. Controls use seed 2425 and three permutations where applicable.
Other inputs or settings require a new disclosure review. Local helpers
outside __all__ can return individual evidence or small cells.

The frozen screen rewards equal raw codes. Head, spouse and child retain
their meanings across these six pairs of rosters, but relationship codes
8–10 change meaning. Some Côte d'Ivoire s01q16 labels also move.
Interpret the benchmark as agreement under that coding. The Togo production
rule uses none of these scores.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from scipy.optimize import linear_sum_assignment

from .country import Country
from .local_tools import LocalSourceUnavailable, get_dataframe, local_source_only
from .paths import countries_root

__all__ = [
    "audit_served_country_panel_links",
    "audit_cotedivoire_within_cluster_recovery",
    "audit_togo_panel_linkability",
    "validate_registered_panels",
    "run_all_audits",
]

_Key = tuple[int, int]
_PANELS = {"Benin": "ben", "Togo": "tgo", "Senegal": "sen", "Mali": "mli", "Niger": "ner"}
_TIERS = ("dob_anchor", "ehcvm_rule", "ultra", "high")
_KEY_COLUMNS = ["grappe", "menage"]
_ROSTER_FIELDS = ["s01q01", "s01q02", "s01q03a", "s01q03b", "s01q03c", "s01q04a",
                  "s01q14", "s01q16"]
_PRELOAD_FIELDS = ["s01qpreload_pid", "s01qpreload_sex", "s01qpreload_age",
                   "s01qpreload_relation"]


# Whole-release SHA-256 fingerprints from the #2425 review. Only the
# approved views can be released together. Recheck all denominators,
# complementary cells and overlaps before admitting another release.
# Row order matters for the seeded Togo control. JSON map order does not.
_PROJECTIONS = {
    "Benin": "f082a916ccef5e379ffb125978d35dc50bbe0868c515c35af2e2ea15e6e2beb7",
    "Benin-detail": "b8454b2167582b9bb5f0a60aeae79445b87a250bfce17c40467d2a95d301611e",
    "CotedIvoire": "da5348b3e482c38e295d739df697b274f841701d80fd7149e5e550ce6268d67a",
    "CotedIvoire-headers": "04d0e8da80daa0e46f3dc40a6593ccdff9696cf84e1d084e67caa2da257bded7",
    "Mali": "cc154f62338d98cf2e9579a52dfc26149ae778da6790bc356fc0aa4b520fe7e0",
    "Niger": "29c0aa72ca495cf56850aab552ead6d86143d69b9896a3316b88a464c6d057d6",
    "Senegal": "2040ff949739f31d590fd6cbabb9f9bd9ddde54e3de63d0b6904502fe26241ad",
    "Senegal-detail": "cc19c3a498e58caca2f933758d8af42c2a50bde5814bb10869e60d4ad035d22b",
    "Togo": "c460fa6ebf71cd6264c1801ac626799b881897e9172d9c9c8d935089ac1d31f3",
    "Togo-detail": "c54c799a9da597abfbaccaafaec5de2cdbe60a8e80b399da089482fdc0d8633d",
}
#: Togo's corrections to the weights flag by name (maintainer, 2026-12-31, GH #2748),
#: written out here apart from the crosswalk's own list so that the two check each other.
_TOGO_RELINKED = {(48, 8): (48, 11), (76, 15): (76, 5), (377, 1): (377, 3), (470, 3): (470, 7)}
_TOGO_UNLINKED = {(470, 7)}
_TOGO_LINKED = {
    (24, 5), (32, 8), (44, 2), (50, 1), (55, 2), (55, 6), (91, 1), (95, 3),
    (147, 6), (152, 5), (178, 8), (324, 1), (326, 2), (392, 6), (405, 10), (414, 2),
    (415, 2), (416, 8), (435, 6), (446, 5), (470, 4), (477, 9), (501, 8), (539, 6),
}
_REFERENCES = {
    "Benin": "7c21bf77ef91e1e4056eb40000cea8760f13df75724b2c304519f6f499300f53",
    "Mali": "681ee2619fb1596ff5c95f9168d4df77fd0bbfca046af72dfa3724454abdc198",
    "Niger": "4d4afdf3f60d72889bc5f21301c86eb642e4055b663a6bfa0029b9943f921848",
    "Senegal": "592eed76773fc18e60fe2edf3a98e94182dd32886ef9e5f9d330a5320fc7e971",
    "Togo": "6075b7c787b0b8c299ecf31e06bb5bcb1d89481f5ad93d104b2eb4b071d91235",
}


def _rate(num: int, den: int) -> float | None:
    return round(num / den, 6) if den else None


# The fixed screen discounts exact dates on these calendar days.
HEAPED_MONTH_DAYS: frozenset[tuple[int, int]] = frozenset({
    (1, 1),
    (6, 15),
    (6, 30),
    (7, 1),
    (12, 31),
})

STILL_MEMBER: int = 1
DEPARTED_MEMBER: int = 2
HEAD_REL: int = 1
SPOUSE_REL: int = 2
CHILD_REL: int = 3


@dataclass(frozen=True, repr=False)
class MemberRecord:
    """Normalized person record extracted from an EHCVM Section 1 (``s01``) roster."""

    pid: int
    sex: int | None
    birth_year: int | None
    age: float | None
    dob: tuple[int, int, int] | None
    is_nondefault_dob: bool
    rel: int
    religion: int = -1
    ethnicity: int = -1
    preloaded_status: int | None = None
    preload_pid: int | None = None
    preload_sex: int | None = None
    preload_age: float | None = None
    preload_rel: int | None = None


@dataclass(frozen=True, repr=False)
class PairScore:
    """Optimal 1-to-1 member-matching similarity summary for one (2018, 2021) pair."""

    score: float
    nondefault_dob_matches: int
    exact_dob_matches: int
    exact_year_matches: int
    within_1_matches: int
    within_5_matches: int
    head_match_1: int
    head_match_5: int
    spouse_match_1: int
    child_match_1: int
    ehcvm_core_pass: bool
    n_18: int
    n_21: int


def _valid_int(val: Any) -> int | None:
    if val is None or pd.isna(val):
        return None
    return int(round(float(val)))


def _valid_float(val: Any) -> float | None:
    if val is None or pd.isna(val):
        return None
    return float(val)


def extract_members_from_s01(
    s01: pd.DataFrame,
    *,
    survey_year: int,
    is_followup: bool = False,
    born_cutoff: int | None = None,
    include_departed: bool = False,
) -> dict[tuple[int, int], list[MemberRecord]]:
    """Parse an EHCVM ``s01`` DataFrame (numeric codes) into per-household member lists.

    Parameters
    ----------
    s01
        Section 1 DataFrame read with ``convert_categoricals=False``.
    survey_year
        Survey baseline year (e.g. ``2018`` or ``2021``) used to bridge missing birth
        years from reported age ``s01q04a`` and vice versa.
    is_followup
        When True, uses ``membres__id`` (falling back to ``s01q00a``) as person ID and
        reads ``s01q00aa`` / ``s01qpreload_*`` columns when present.
    born_cutoff
        If provided, excludes members whose resolved birth year exceeds ``born_cutoff``
        (the fixed screen uses ``2019`` inclusive).
        Departed preloaded rows (``s01q00aa == 2``) are always kept when
        ``include_departed=True``.
    include_departed
        When False (default), drops departed preloaded rows (``s01q00aa == 2``) and
        rows missing either sex or birth year.  When True, retains departed preloaded
        rows so departed 2018-19 heads and members can be audited fairly.
    """
    n = len(s01)
    if n == 0:
        return {}

    pid_col = "membres__id" if (is_followup and "membres__id" in s01.columns) else "s01q00a"
    grappe = pd.to_numeric(s01["grappe"], errors="coerce")
    menage = pd.to_numeric(s01["menage"], errors="coerce")
    pid = pd.to_numeric(s01[pid_col], errors="coerce")
    sex = pd.to_numeric(s01["s01q01"], errors="coerce")
    rel = pd.to_numeric(s01["s01q02"], errors="coerce")

    raw_day = pd.to_numeric(s01["s01q03a"], errors="coerce") if "s01q03a" in s01.columns else pd.Series(np.nan, index=s01.index)
    raw_mon = pd.to_numeric(s01["s01q03b"], errors="coerce") if "s01q03b" in s01.columns else pd.Series(np.nan, index=s01.index)
    raw_yr = pd.to_numeric(s01["s01q03c"], errors="coerce") if "s01q03c" in s01.columns else pd.Series(np.nan, index=s01.index)
    raw_age = pd.to_numeric(s01["s01q04a"], errors="coerce") if "s01q04a" in s01.columns else pd.Series(np.nan, index=s01.index)

    valid_yr = raw_yr.where(raw_yr.between(1900, survey_year))
    valid_age = raw_age.where(raw_age.between(0, 120))
    resolved_yr = valid_yr.fillna(survey_year - valid_age)
    resolved_age = valid_age.fillna(survey_year - valid_yr)

    relig = pd.to_numeric(s01["s01q14"], errors="coerce") if "s01q14" in s01.columns else pd.Series(np.nan, index=s01.index)
    eth = pd.to_numeric(s01["s01q16"], errors="coerce") if "s01q16" in s01.columns else pd.Series(np.nan, index=s01.index)
    aa = pd.to_numeric(s01["s01q00aa"], errors="coerce") if "s01q00aa" in s01.columns else pd.Series(np.nan, index=s01.index)

    ppid = pd.to_numeric(s01["s01qpreload_pid"], errors="coerce") if "s01qpreload_pid" in s01.columns else pd.Series(np.nan, index=s01.index)
    psex = pd.to_numeric(s01["s01qpreload_sex"], errors="coerce") if "s01qpreload_sex" in s01.columns else pd.Series(np.nan, index=s01.index)
    page = pd.to_numeric(s01["s01qpreload_age"], errors="coerce") if "s01qpreload_age" in s01.columns else pd.Series(np.nan, index=s01.index)
    prel = pd.to_numeric(s01["s01qpreload_relation"], errors="coerce") if "s01qpreload_relation" in s01.columns else pd.Series(np.nan, index=s01.index)

    out: dict[tuple[int, int], list[MemberRecord]] = defaultdict(list)
    for g, m, p, sx, by, ag, dy, mo, ry, rl, rg, et, st, pp, ps, pa, pr in zip(
        grappe.to_numpy(),
        menage.to_numpy(),
        pid.to_numpy(),
        sex.to_numpy(),
        resolved_yr.to_numpy(),
        resolved_age.to_numpy(),
        raw_day.to_numpy(),
        raw_mon.to_numpy(),
        raw_yr.to_numpy(),
        rel.to_numpy(),
        relig.to_numpy(),
        eth.to_numpy(),
        aa.to_numpy(),
        ppid.to_numpy(),
        psex.to_numpy(),
        page.to_numpy(),
        prel.to_numpy(),
    ):
        if pd.isna(g) or pd.isna(m):
            continue
        status = _valid_int(st)
        is_departed = status == DEPARTED_MEMBER
        if is_departed and not include_departed:
            continue

        by_int = _valid_int(by)
        sx_int = _valid_int(sx)
        if not is_departed:
            if born_cutoff is not None and by_int is not None and by_int > born_cutoff:
                continue
            if not include_departed and (sx_int is None or by_int is None):
                continue

        dob: tuple[int, int, int] | None = None
        if (
            pd.notna(ry)
            and pd.notna(mo)
            and pd.notna(dy)
            and 1900 <= float(ry) <= survey_year
            and 1 <= float(mo) <= 12
            and 1 <= float(dy) <= 31
        ):
            dob = (int(round(float(ry))), int(round(float(mo))), int(round(float(dy))))
        nd_dob = dob is not None and (dob[1], dob[2]) not in HEAPED_MONTH_DAYS

        out[(int(g), int(m))].append(
            MemberRecord(
                pid=_valid_int(p) if pd.notna(p) else -1,
                sex=sx_int,
                birth_year=by_int,
                age=_valid_float(ag),
                dob=dob,
                is_nondefault_dob=nd_dob,
                rel=_valid_int(rl) or 0,
                religion=_valid_int(rg) if pd.notna(rg) else -1,
                ethnicity=_valid_int(et) if pd.notna(et) else -1,
                preloaded_status=status,
                preload_pid=_valid_int(pp),
                preload_sex=_valid_int(ps),
                preload_age=_valid_float(pa),
                preload_rel=_valid_int(pr),
            )
        )
    return dict(out)


def max_bipartite_member_matches(
    members_a: Sequence[MemberRecord],
    members_b: Sequence[MemberRecord],
    *,
    year_tol: int = 1,
    rel_code: int | None = None,
) -> int:
    """Maximum 1-to-1 member pairings on equal sex and ``|birth_year_a - birth_year_b| <= year_tol``."""
    matched = 0
    for sx in (1, 2):
        xa = sorted(
            r.birth_year
            for r in members_a
            if r.sex == sx
            and r.birth_year is not None
            and (rel_code is None or r.rel == rel_code)
        )
        xb = sorted(
            r.birth_year
            for r in members_b
            if r.sex == sx
            and r.birth_year is not None
            and (rel_code is None or r.rel == rel_code)
        )
        i = j = 0
        while i < len(xa) and j < len(xb):
            if abs(xa[i] - xb[j]) <= year_tol:
                matched += 1
                i += 1
                j += 1
            elif xa[i] < xb[j]:
                i += 1
            else:
                j += 1
    return matched


def person_similarity_weight(p18: MemberRecord, p21: MemberRecord) -> float:
    """Positive similarity weight for pairing one 2018-19 member with one 2021-22 member.

    Returns ``0.0`` whenever sex disagrees or birth years differ by more than 1 year.
    Matching date components receive 6.0 off the heaping list and 3.5 on
    it. The parser checks component ranges separately, so an impossible
    calendar date can qualify. Birth years alone receive 2.5 if equal and
    1.0 within a year. Bonuses for equal positive raw relationship, religion
    and ethnicity codes can move a score across a cutoff. In particular,
    s01q02 code 8 means other relatives at baseline and nephews or nieces
    at follow-up. Equal codes need not describe the same role.
    """
    if p18.sex is None or p21.sex is None or p18.sex != p21.sex:
        return 0.0
    if p18.birth_year is None or p21.birth_year is None:
        return 0.0
    dy = abs(p18.birth_year - p21.birth_year)
    if dy > 1:
        return 0.0

    if p18.is_nondefault_dob and p21.is_nondefault_dob and p18.dob == p21.dob:
        weight = 6.0
    elif p18.dob is not None and p21.dob is not None and p18.dob == p21.dob:
        weight = 3.5
    elif dy == 0:
        weight = 2.5
    else:
        weight = 1.0

    if p18.rel > 0 and p18.rel == p21.rel:
        weight += 0.6 if p18.rel in (HEAD_REL, SPOUSE_REL) else 0.3
    if p18.religion > 0 and p18.religion == p21.religion:
        weight += 0.15
    if p18.ethnicity > 0 and p18.ethnicity == p21.ethnicity:
        weight += 0.25
    return weight


def score_household_pair(
    members_18: Sequence[MemberRecord],
    members_21: Sequence[MemberRecord],
) -> PairScore:
    """Compute optimal 1-to-1 member assignment score and discrete match statistics."""
    valid_18 = [m for m in members_18 if m.sex is not None and m.birth_year is not None]
    valid_21 = [m for m in members_21 if m.sex is not None and m.birth_year is not None]
    n18, n21 = len(valid_18), len(valid_21)
    if n18 == 0 or n21 == 0:
        return PairScore(0.0, 0, 0, 0, 0, 0, 0, 0, 0, 0, False, n18, n21)

    cost = np.zeros((n18, n21), dtype=float)
    for i, p1 in enumerate(valid_18):
        for j, p2 in enumerate(valid_21):
            w = person_similarity_weight(p1, p2)
            if w > 0.0:
                cost[i, j] = -w

    row_ind, col_ind = linear_sum_assignment(cost)
    total = 0.0
    nd_dob = exact_dob = exact_yr = within_1 = 0
    head_1 = spouse_1 = child_1 = 0
    for i, j in zip(row_ind, col_ind):
        w = -float(cost[i, j])
        if w <= 0.0:
            continue
        total += w
        p1, p2 = valid_18[i], valid_21[j]
        if p1.dob is not None and p2.dob is not None and p1.dob == p2.dob:
            exact_dob += 1
            if p1.is_nondefault_dob and p2.is_nondefault_dob:
                nd_dob += 1
        dy = abs(p1.birth_year - p2.birth_year)
        if dy == 0:
            exact_yr += 1
        if dy <= 1:
            within_1 += 1
        if p1.rel == HEAD_REL and p2.rel == HEAD_REL and dy <= 1:
            head_1 = 1
        if p1.rel == SPOUSE_REL and p2.rel == SPOUSE_REL and dy <= 1:
            spouse_1 += 1
        if p1.rel == CHILD_REL and p2.rel == CHILD_REL and dy <= 1:
            child_1 += 1

    within_5 = max_bipartite_member_matches(valid_18, valid_21, year_tol=5)
    head_5 = max_bipartite_member_matches(valid_18, valid_21, year_tol=5, rel_code=HEAD_REL)

    # The #2751 variant counts the weighted assignment, unlike the separate
    # maximum-cardinality comparisons in bench/ehcvm_people_search.py.
    ch_min = min(
        sum(1 for m in valid_18 if m.rel == CHILD_REL),
        sum(1 for m in valid_21 if m.rel == CHILD_REL),
    )
    family_ok = spouse_1 >= 1 or (child_1 >= 2 and 2 * child_1 >= ch_min)
    ehcvm_core = bool(
        head_1 >= 1
        and family_ok
        and within_1 >= 3
        and 2 * within_1 >= min(n18, n21)
        and exact_yr >= 3
    )

    return PairScore(
        score=round(total, 6),
        nondefault_dob_matches=nd_dob,
        exact_dob_matches=exact_dob,
        exact_year_matches=exact_yr,
        within_1_matches=within_1,
        within_5_matches=within_5,
        head_match_1=head_1,
        head_match_5=min(head_5, 1),
        spouse_match_1=spouse_1,
        child_match_1=child_1,
        ehcvm_core_pass=ehcvm_core,
        n_18=n18,
        n_21=n21,
    )


def _age_or_birth_year_close(
    by_18: int | None,
    age_18: float | None,
    by_21: int | None,
    age_21: float | None,
    *,
    tol: float = 5.0,
    age_gap: float = 3.0,
) -> bool:
    if by_18 is not None and by_21 is not None and abs(by_21 - by_18) <= tol:
        return True
    if age_18 is not None and age_21 is not None and abs(age_21 - (age_18 + age_gap)) <= tol:
        return True
    return False


def _evaluate_link_set(
    pairs: Sequence[tuple[_Key, _Key]],
    members_18: Mapping[_Key, Sequence[MemberRecord]],
    members_21_all: Mapping[_Key, Sequence[MemberRecord]],
    *,
    has_preload_demographics: bool,
) -> dict[str, Any]:
    """Compare registered links or controls.

    Person agreement conditions on a number lookup with usable demographics
    on both sides. Keep the missed lookups and incomplete records in the
    coverage counts. Controls can therefore have different denominators.
    Household evidence counts use all input pairs.
    """
    n_pairs = len(pairs)
    pre_cur_total = pre_cur_comparable = pre_cur_y1 = pre_cur_y5 = 0
    pre_dep_total = pre_dep_comparable = pre_dep_demo_y5 = 0
    hh_pre_cur_match_y5 = hh_pre_all_match_y5 = 0
    hh_head_cur_match = hh_head_cur_or_dep_match = 0
    hh_zero_cur_y1 = hh_zero_cur_y5 = 0

    for gm21, gm18 in pairs:
        if gm18 not in members_18 or gm21 not in members_21_all:
            raise ValueError("Missing roster for a household comparison")
        earlier = members_18[gm18]
        later = members_21_all[gm21]
        current = [r for r in later if r.preloaded_status != DEPARTED_MEMBER]
        by_pid = {r.pid: r for r in earlier if r.pid >= 0}
        cur_pre_ok = dep_pre_ok = dep_head_ok = False
        for person in later:
            # Benin's preload is keyed by the current roster number. Senegal
            # provides an explicit earlier number. If it is absent, a current
            # number alone cannot establish the earlier lookup.
            pid = person.preload_pid if has_preload_demographics else person.pid
            prior = by_pid.get(pid)
            if person.preloaded_status == STILL_MEMBER:
                pre_cur_total += 1
                # The parser has already filled missing birth years from age.
                if (prior is None or prior.sex not in (1, 2) or person.sex not in (1, 2)
                        or prior.birth_year is None or person.birth_year is None):
                    continue
                pre_cur_comparable += 1
                if person.sex != prior.sex:
                    continue
                if abs(prior.birth_year - person.birth_year) <= 1:
                    pre_cur_y1 += 1
                if _age_or_birth_year_close(prior.birth_year, prior.age, person.birth_year, person.age):
                    pre_cur_y5 += 1
                    cur_pre_ok = True
            elif person.preloaded_status == DEPARTED_MEMBER:
                pre_dep_total += 1
                if (not has_preload_demographics or person.preload_sex not in (1, 2)
                        or person.preload_age is None or not 0 <= person.preload_age <= 120):
                    continue
                if prior is None or prior.sex not in (1, 2) or prior.age is None:
                    continue
                pre_dep_comparable += 1
                if prior.sex == person.preload_sex and abs(prior.age - person.preload_age) <= 5:
                    pre_dep_demo_y5 += 1
                    dep_pre_ok = True
                    if person.preload_rel == prior.rel == HEAD_REL:
                        dep_head_ok = True

        hh_pre_cur_match_y5 += cur_pre_ok
        hh_pre_all_match_y5 += cur_pre_ok or dep_pre_ok
        head_ok = any(
            a.sex is not None and a.sex == b.sex
            and _age_or_birth_year_close(a.birth_year, a.age, b.birth_year, b.age)
            for a in earlier if a.rel == HEAD_REL for b in current if b.rel == HEAD_REL
        )
        hh_head_cur_match += head_ok
        hh_head_cur_or_dep_match += head_ok or dep_head_ok
        hh_zero_cur_y1 += not max_bipartite_member_matches(earlier, current, year_tol=1)
        hh_zero_cur_y5 += not max_bipartite_member_matches(earlier, current, year_tol=5)

    combined_den = pre_cur_comparable + pre_dep_comparable
    result = {
        "n_links": n_pairs,
        "preloaded_current_total": pre_cur_total,
        "preloaded_current_comparable": pre_cur_comparable,
        "preloaded_current_unavailable": pre_cur_total - pre_cur_comparable,
        "preloaded_departed_total": pre_dep_total,
        "preloaded_departed_comparable": pre_dep_comparable,
        "preloaded_departed_unavailable": pre_dep_total - pre_dep_comparable,
        "preloaded_all_demo_denominator": combined_den,
    }
    # A separate current or departed numerator could expose sparse
    # departures by subtraction. Publish only the combined numerator
    # when the baseline demographics of departed members are available.
    measures = [
        ("preloaded_current_pid_sex_y1", pre_cur_y1, pre_cur_comparable),
        ("preloaded_all_demo_y5", pre_cur_y5 + pre_dep_demo_y5, combined_den),
        ("hh_with_preloaded_current_match_y5", hh_pre_cur_match_y5, n_pairs),
        ("hh_head_current_match", hh_head_cur_match, n_pairs),
        ("hh_zero_overlap_current_y1", hh_zero_cur_y1, n_pairs),
        ("hh_zero_overlap_current_y5", hh_zero_cur_y5, n_pairs),
    ]
    if has_preload_demographics:
        measures.extend([
            ("hh_with_preloaded_all_match_y5", hh_pre_all_match_y5, n_pairs),
            ("hh_head_current_or_departed_match", hh_head_cur_or_dep_match, n_pairs),
        ])
    else:
        measures.append(("preloaded_current_pid_sex_y5", pre_cur_y5, pre_cur_comparable))
    for name, num, den in measures:
        result[name] = num if den else None
        result[name + "_rate"] = _rate(num, den)
    return result


def _within_cluster_control(
    links: Sequence[tuple[_Key, _Key]],
    members_18: Mapping[_Key, Sequence[MemberRecord]],
    seed: int,
) -> list[tuple[_Key, _Key]]:
    """Draw one other household with replacement, in the specified link order."""
    by_cluster: dict[int, list[_Key]] = defaultdict(list)
    for key in sorted(members_18):
        by_cluster[key[0]].append(key)

    rng = np.random.default_rng(seed)
    control = []
    for current, prior in links:
        others = [key for key in by_cluster[prior[0]] if key != prior]
        if others:
            control.append((current, others[int(rng.integers(len(others)))]))
    return control


def evaluate_served_links(
    links: Sequence[tuple[_Key, _Key]],
    members_18: Mapping[_Key, Sequence[MemberRecord]],
    members_21_all: Mapping[_Key, Sequence[MemberRecord]],
    *,
    has_preload_demographics: bool = False,
    seed: int = 2425,
) -> dict[str, Any]:
    """Local comparison against a within-cluster draw. Small groups are possible."""
    sorted_links = sorted(links)
    served = _evaluate_link_set(
        sorted_links,
        members_18,
        members_21_all,
        has_preload_demographics=has_preload_demographics,
    )

    chance = _evaluate_link_set(
        _within_cluster_control(sorted_links, members_18, seed),
        members_18,
        members_21_all,
        has_preload_demographics=has_preload_demographics,
    )
    return {
        "n_links": len(sorted_links),
        "n_same_grappe": sum(1 for a, b in sorted_links if a[0] == b[0]),
        "n_same_grappe_menage": sum(1 for a, b in sorted_links if a == b),
        "has_preload_demographics": has_preload_demographics,
        "seed": seed,
        "served": served,
        "chance": chance,
    }


def _passes_match_tier(
    best: PairScore,
    margin_score: float,
    margin_exact_year: int,
    *,
    tier: str,
) -> bool:
    """Screen one candidate using uncalibrated score margins."""
    if tier == "dob_anchor":
        return bool(best.nondefault_dob_matches >= 1 and best.score >= 6.5 and margin_score >= 5.0)
    if tier == "ehcvm_rule":
        return bool(best.ehcvm_core_pass and margin_exact_year >= 2)
    if tier == "ultra":
        return bool(
            (best.nondefault_dob_matches >= 1 and best.score >= 6.5 and margin_score >= 5.0)
            or (best.ehcvm_core_pass and margin_exact_year >= 2 and best.score >= 10.0 and margin_score >= 4.5)
        )
    if tier == "high":
        return bool(
            (best.nondefault_dob_matches >= 1 and best.score >= 6.5 and margin_score >= 4.5)
            or (
                best.score >= 9.5
                and margin_score >= 4.5
                and best.exact_year_matches >= 2
                and best.within_1_matches >= 2
                and best.head_match_1 >= 1
            )
        )
    raise ValueError(f"Unknown match tier: {tier!r}")


@dataclass(frozen=True, repr=False)
class _Best:
    target: _Key
    score: PairScore
    margin: float
    year_margin: int
    n_compared: int


def _compute_best_cluster_candidates(
    members_18: Mapping[_Key, Sequence[MemberRecord]],
    members_21: Mapping[_Key, Sequence[MemberRecord]],
    keys_21: Iterable[_Key],
    *,
    cluster_remap: Mapping[int, int] | None = None,
) -> dict[_Key, _Best | None]:
    """Rank baseline households separately for each candidate, without reference links."""
    by_cluster: dict[int, list[_Key]] = defaultdict(list)
    for key in sorted(members_18):
        if members_18[key]:
            by_cluster[key[0]].append(key)

    best: dict[_Key, _Best | None] = {}
    for key in sorted(keys_21):
        if key in best:
            raise ValueError("Duplicate follow-up candidate")
        current = members_21.get(key)
        cluster = key[0] if cluster_remap is None else cluster_remap.get(key[0])
        targets = by_cluster.get(cluster, ())
        if not current or not targets:
            best[key] = None
            continue

        scored = [(target, score_household_pair(members_18[target], current)) for target in targets]
        scored.sort(key=lambda row: (row[1].score, row[1].nondefault_dob_matches,
                                     row[1].exact_year_matches, row[1].within_1_matches), reverse=True)
        target, first = scored[0]
        runner = scored[1][1].score if len(scored) > 1 else 0.0
        most_exact = max((s.exact_year_matches for _, s in scored[1:]), default=0)
        best[key] = _Best(target, first, round(first.score - runner, 6),
                          first.exact_year_matches - most_exact, len(scored))
    return best


def _select(
    best: Mapping[_Key, _Best | None], tier: str
) -> tuple[dict[_Key, _Key], dict[str, int]]:
    """Reject tied positive scores and every claimant on a disputed target."""
    if tier not in _TIERS:
        raise ValueError("Unknown match tier")
    claims = {}
    evaluated = comparisons = ties = 0
    for key, row in best.items():
        if row is None:
            continue
        evaluated += 1
        comparisons += row.n_compared
        if row.score.score > 0 and row.margin == 0:
            ties += 1
        elif _passes_match_tier(row.score, row.margin, row.year_margin, tier=tier):
            claims[key] = row.target
    frequency = Counter(claims.values())
    selected = {key: target for key, target in claims.items() if frequency[target] == 1}
    return selected, {
        "n_candidates": len(best),
        "n_evaluated": evaluated,
        "n_comparisons": comparisons,
        "n_unevaluable": len(best) - evaluated,
        "n_exact_score_ties": ties,
        "n_below_tier": evaluated - ties - len(claims),
        "n_raw_matched": len(claims),
        "n_collisions_dropped": len(claims) - len(selected),
        "n_unique_matched": len(selected),
        "n_unselected": len(best) - len(selected),
    }


def _selection_summary(
    best: Mapping[_Key, _Best | None], tier: str, *, number_split: bool = False,
) -> dict[str, Any]:
    selected, counts = _select(best, tier)
    # Publishing the pre-collision pass count or ties separately can reveal
    # a sparse collision count by subtraction. Pool both forms of ambiguity.
    counts["n_ambiguous"] = counts.pop("n_exact_score_ties") + counts.pop("n_collisions_dropped")
    counts.pop("n_raw_matched")
    if tier != "ultra":
        # Ties are shared across tiers: avoid exposing differences in collisions.
        counts.pop("n_ambiguous")
        counts.pop("n_below_tier")
    if number_split:
        same = sum(current == target for current, target in selected.items())
        counts["n_same_menage"] = same
        counts["n_different_menage"] = len(selected) - same
    return {
        "tier": tier,
        **counts,
        "unique_match_rate": _rate(len(selected), counts["n_evaluated"]),
    }


def match_within_clusters(
    members_18: Mapping[_Key, Sequence[MemberRecord]],
    members_21: Mapping[_Key, Sequence[MemberRecord]],
    keys_21: Iterable[_Key],
    *,
    tier: str = "ultra",
    enforce_one_to_one: bool = True,
) -> dict[str, Any]:
    """Local selection counts after dropping competing claims. No release checks."""
    if not enforce_one_to_one:
        raise ValueError("Cannot retain collisions as unique household selections")
    best = _compute_best_cluster_candidates(members_18, members_21, keys_21)
    return _selection_summary(best, tier)


def _derange_clusters(clusters: Sequence[int], rng: np.random.Generator) -> dict[int, int]:
    """Build a deterministic derangement (no fixed points) over cluster IDs."""
    arr = list(clusters)
    if len(arr) < 2:
        raise ValueError("Need at least 2 clusters to construct a mismatched-cluster permutation")
    perm = list(rng.permutation(arr))
    for i in range(len(arr)):
        if perm[i] == arr[i]:
            j = (i + 1) % len(arr)
            perm[i], perm[j] = perm[j], perm[i]
    return {int(a): int(b) for a, b in zip(arr, perm)}


def _permutation_selection(
    members_18: Mapping[_Key, Sequence[MemberRecord]],
    members_21: Mapping[_Key, Sequence[MemberRecord]],
    keys_21: Iterable[_Key],
    *,
    n_permutations: int = 3,
    seed: int = 2425,
    tiers: Sequence[str] = ("ultra",),
) -> dict[str, Any]:
    """Selection under mismatched clusters. No adjudicated outcomes enter this control."""
    if n_permutations < 1:
        raise ValueError("n_permutations must be >= 1")
    clusters = sorted({g for g, _ in members_18})
    keys = sorted(keys_21)
    rng = np.random.default_rng(seed)
    evaluated = 0
    counts = Counter()
    for _ in range(n_permutations):
        scored = _compute_best_cluster_candidates(
            members_18, members_21, keys, cluster_remap=_derange_clusters(clusters, rng)
        )
        evaluated += sum(row is not None for row in scored.values())
        for tier in tiers:
            selected, _ = _select(scored, tier)
            counts[tier] += len(selected)
    return {
        tier: {
            "n_permutations": n_permutations,
            "seed": seed,
            "n_evaluated": evaluated,
            "n_selected": counts[tier],
            "selection_rate": _rate(counts[tier], evaluated),
        }
        for tier in tiers
    }


def _read(path: Path, columns: list[str]) -> pd.DataFrame:
    """Use only admitted Stata sources. Never fall through to a download."""
    with local_source_only(path):
        return get_dataframe(path, convert_categoricals=False, columns=columns)


def _fixed_controls(seed: int, n_permutations: int = 3) -> None:
    """Repeated queries with different controls permit differencing."""
    if (type(seed) is not int or seed != 2425
            or type(n_permutations) is not int or n_permutations != 3):
        raise ValueError("Publication requires seed=2425 and n_permutations=3")


def _private_source_errors(read):
    """Reader, formatter and JSON errors can contain source values."""
    @wraps(read)
    def checked(*args, **kwargs):
        try:
            return read(*args, **kwargs)
        except LocalSourceUnavailable:
            error = LocalSourceUnavailable("A local EHCVM benchmark source is unavailable")
        except Exception:
            error = ValueError("Cannot verify EHCVM benchmark inputs or reference maps")
        # Leave the handler before raising so there is no private exception chain.
        raise error

    return checked


def _projection(digest, path: Path, columns: list[str]) -> pd.DataFrame:
    """Bind the report to all rows and fields actually read, before filtering."""
    # Keep exactly the columns we attest. The parser also recognizes
    # optional fields if an over-wide reader happens to supply them.
    frame = _read(path, columns)[columns]
    # DataFrame.to_json rounds values and encodes infinities as missing.
    rows = frame.to_numpy(dtype=object, na_value=None).tolist()
    digest.update(json.dumps([path.name, columns, rows], separators=(",", ":"), allow_nan=False).encode())
    return frame


def _coordinates(frame: pd.DataFrame, person: str | None = None) -> pd.DataFrame:
    """Keep the checked conversion, including for integral decimal strings."""
    fields = _KEY_COLUMNS + ([person] if person else [])
    values = frame[fields].apply(pd.to_numeric, errors="coerce")
    if not (values.gt(0) & values.mod(1).eq(0)).fillna(False).all(axis=None):
        raise ValueError("Expected a positive integral roster or household key")
    return values


def _check_keys(frame: pd.DataFrame, *, person: str | None = None) -> None:
    """Refuse corrupt coordinates before the integer conversion in the parser."""
    values = _coordinates(frame, person)
    if values.empty:
        raise ValueError("Missing roster or household keys")
    if values.duplicated().any():
        raise ValueError("Duplicate roster or household key")


def _keys(frame: pd.DataFrame) -> list[_Key]:
    return [(int(g), int(m)) for g, m in _coordinates(frame).itertuples(index=False, name=None)]


@dataclass(repr=False)
class _Rounds:
    cover_rows: int
    early: pd.DataFrame
    late: pd.DataFrame
    baseline: dict[_Key, list[MemberRecord]]
    followup: dict[_Key, list[MemberRecord]]
    status: dict[str, int]
    projection_digest: str | None = None


def _load_rounds(
    country: str, *, full_rosters: bool = False, togo_indicators: bool = False,
) -> _Rounds:
    """Load admitted projections. Exclude link fields from the five-panel benchmark."""
    if country not in _PANELS and country != "CotedIvoire":
        raise ValueError("Unsupported EHCVM country")
    if togo_indicators and country != "Togo":
        raise ValueError("Togo indicators require the Togo survey")
    digest = hashlib.sha256()
    root = countries_root() / country
    civ = country == "CotedIvoire"
    suffix = "civ" if civ else _PANELS[country]
    first = "2018/Data1" if country == "Togo" else "2018-19/Data"
    earlier = root / first / ("Menage" if civ else "")
    later = root / "2021-22/Data"
    early_suffix = "CIV" if civ else suffix

    early = _projection(digest, earlier / f"s00_me_{early_suffix}2018.dta", _KEY_COLUMNS)
    extra = ["s00q07d", "s00q08"] if civ else []
    if togo_indicators:
        extra = ["s00q07d", "s00q07f1", "s00q07f2", "vague"]
    late = _projection(digest, later / f"s00_me_{suffix}2021.dta", _KEY_COLUMNS + ["PanelHH"] + extra)
    _check_keys(early)
    _check_keys(late)
    cover_rows = len(late)
    if civ:
        if not late.s00q08.isin([1, 2, 3]).all():
            raise ValueError("Unexpected interview status")
        late = late.loc[late.s00q08.isin([1, 2])].copy()
        if not late.s00q07d.isin([1, 2]).all():
            raise ValueError("Missing or unknown prior-interview answer")
    if not late.PanelHH.isin([1, 2 if country == "Mali" else 0]).all():
        raise ValueError("Missing or unknown cover panel flag")
    if togo_indicators and not late.s00q07f1.notna().equals(late.s00q07f2.notna()):
        raise ValueError("Incomplete explicit Togo pointer")
    if civ or togo_indicators:
        weights = _projection(digest, later / f"ehcvm_ponderations_{suffix}2021.dta", _KEY_COLUMNS + ["panel"])
        _check_keys(weights)
        if set(_keys(late)) != set(_keys(weights)):
            raise ValueError("Cover interviews and weights have different household keys")
        late = late.merge(weights, on=_KEY_COLUMNS, how="left", validate="one_to_one")
        if not late.panel.isin([1, 0 if civ else 2]).all():
            raise ValueError("Missing or unknown weights panel flag")
        if civ and not late.PanelHH.eq(late.panel).all():
            raise ValueError("Review conflicting Côte d'Ivoire panel flags")

    status = {}

    def roster(path, cover, *, followup):
        person = "membres__id" if followup else "s01q00a"
        fields = _KEY_COLUMNS + [person]
        if full_rosters:
            fields.extend(["s01q01", "s01q02", "s01q03c", "s01q04a"])
        else:
            fields.extend(_ROSTER_FIELDS)
        if followup and not civ:
            fields.append("s01q00aa")
            if togo_indicators:
                fields.append("s01q00d")
            if full_rosters and country == "Senegal":
                fields.extend(_PRELOAD_FIELDS)
        raw = _projection(digest, path, fields)
        _check_keys(raw, person=person)
        if "s01qpreload_pid" in raw:
            numbered = raw.s01q00aa.isin([1, 2]) & raw.s01qpreload_pid.notna()
            if numbered.any():
                _check_keys(raw.loc[numbered], person="s01qpreload_pid")
        if set(_keys(raw)) != set(_keys(cover)):
            raise ValueError("Cover interviews and roster have different household keys")
        if not raw.s01q01.dropna().isin([1, 2]).all():
            raise ValueError("Unknown roster sex code")
        if followup and not civ:
            statuses = [1, 2, 3] if country == "Benin" else [1, 2]
            if not raw.s01q00aa.dropna().isin(statuses).all():
                raise ValueError("Unknown roster retention code")
        if togo_indicators and followup:
            # s01q00d value labels are 1 Nouveau membre and 2 Oublié.
            status["s01q00aa_nonnull_rows"] = int(raw.s01q00aa.notna().sum())
            status["s01q00d_oublie_rows"] = int(raw.s01q00d.eq(2).sum())
            status["s01q00d_nouveau_rows"] = int(raw.s01q00d.eq(1).sum())
        return extract_members_from_s01(
            raw, survey_year=2021 if followup else 2018, is_followup=followup,
            born_cutoff=2019 if followup and not full_rosters else None,
            include_departed=full_rosters,
        )

    return _Rounds(
        cover_rows, early, late,
        roster(earlier / f"s01_me_{early_suffix}2018.dta", early, followup=False),
        roster(later / f"s01_me_{suffix}2021.dta", late, followup=True),
        status, digest.hexdigest(),
    )


@_private_source_errors
def _benchmark_rounds(
    country: str, *, full_rosters: bool = False, togo_indicators: bool = False,
) -> _Rounds:
    """Mutually consistent subsets of the covers and rosters are still subsets."""
    data = _load_rounds(country, full_rosters=full_rosters, togo_indicators=togo_indicators)
    profile = country + ("-detail" if full_rosters or togo_indicators else "")
    if data.projection_digest != _PROJECTIONS[profile]:
        raise ValueError("Unreviewed EHCVM projection")
    return data


def _reference_links(
    panel: Mapping[str, str] | None,
    old_wave: str,
    early_ids: Mapping[str, _Key],
    late_ids: Mapping[str, _Key],
    *,
    niger: bool = False,
) -> dict[_Key, _Key]:
    """Read actual destinations. Never infer continuation from the number or a rename."""
    if not isinstance(panel, Mapping) or not panel:
        raise ValueError("No registered household links")
    links = {}
    for source, target in panel.items():
        if not isinstance(source, str) or not isinstance(target, str):
            raise ValueError("Malformed registered household link")
        wave, _, current = source.partition(",")
        old, _, prior = target.partition(",")
        if not current or not prior or "," in current or "," in prior:
            raise ValueError("Malformed registered household link")
        if niger and (wave, old) == ("2014-15", "2011-12"):
            continue  # ECVM/A is a separate survey.
        if (wave, old) != ("2021-22", old_wave):
            raise ValueError("Unexpected registered wave pair")
        if current not in late_ids or prior not in early_ids:
            raise ValueError("Registered household endpoint missing from its cover")
        if late_ids[current][0] != early_ids[prior][0]:
            raise ValueError("Registered destination outside the search cluster")
        links[late_ids[current]] = early_ids[prior]
    if not links or len(set(links.values())) != len(links):
        raise ValueError("Expected nonempty one-to-one EHCVM links")
    return links


@_private_source_errors
def _registered(country: str, data: _Rounds) -> dict[_Key, _Key]:
    c = Country(country)
    old = "2018" if country == "Togo" else "2018-19"

    def endpoints(cover, wave):
        fmt = c[wave].formatting_functions["i"]
        ids = cover[_KEY_COLUMNS].apply(fmt, axis=1)
        if ids.isna().any() or not ids.is_unique:
            raise ValueError("Non-unique or missing formatted cover identifier")
        return dict(zip(ids, _keys(cover)))

    panel, updated = c.panel_ids, c.updated_ids
    links = _reference_links(
        panel, old, endpoints(data.early, old), endpoints(data.late, "2021-22"),
        niger=country == "Niger",
    )
    # A valid one-to-one subset, a permutation and an independently replaced
    # rename map all pass simple count or endpoint checks. Bind both live
    # maps and their translation by the two Wave formatters to the release.
    if country == "Niger":
        panel = {k: v for k, v in panel.items() if k.startswith("2021-22,")}
        updated = {k: v for k, v in updated.items() if k not in ("2011-12", "2014-15")}
    payload = json.dumps([panel, updated, sorted(links.items())], sort_keys=True,
                         separators=(",", ":"), allow_nan=False)
    if hashlib.sha256(payload.encode()).hexdigest() != _REFERENCES[country]:
        raise ValueError("Unreviewed EHCVM reference")
    return links


def _compare_predictions(
    candidates: Iterable[_Key], selected: Mapping[_Key, _Key], reference: Mapping[_Key, _Key]
) -> dict[str, int]:
    """Score only known destinations. Keep selections without a reference separate."""
    pool = set(candidates)
    known = selected.keys() & reference.keys()
    correct = sum(selected[k] == reference[k] for k in known)
    eligible = len(pool & reference.keys())
    return {
        "n_registered": len(reference),
        "n_registered_candidates": eligible,
        "n_registered_outside_pool": len(reference) - eligible,
        "n_candidates_without_reference": len(pool) - eligible,
        "n_selected_registered": len(known),
        "n_selected_without_reference": len(selected) - len(known),
        "n_correct": correct,
        "n_false_matches": len(known) - correct,
        "n_registered_candidates_unselected": eligible - len(known),
    }


def validate_registered_panels() -> dict[str, Any]:
    """Benchmark the fixed #2751 ultra screen on five EHCVM panels.

    Search every baseline roster in the cluster for every interviewed
    cover-flagged candidate, including new numbers. Resolve collisions before
    opening the reference. Precision and false-match share condition on a
    selection with a registered destination. Recovery includes abstentions.
    The reference contains roster-informed decisions. The rates measure
    agreement with the crosswalk. Physical identity remains unverified.
    The count n_unique_matched includes selections with no known destination.
    """
    if _PANELS.keys() != _REFERENCES.keys():
        raise ValueError("The complete five-panel benchmark is required")
    return _benchmark(_benchmark_rounds, _registered)


def _benchmark(load, register) -> dict[str, Any]:
    """Counts for each country and pooled. Only the public caller attests the inputs."""
    totals = Counter()
    countries = {}
    for country in _PANELS:
        data = load(country)
        candidates = _keys(data.late.loc[data.late.PanelHH.eq(1)])
        best = _compute_best_cluster_candidates(data.baseline, data.followup, candidates)
        selected, counts = _select(best, "ultra")
        reference = register(country, data)
        counts.update(_compare_predictions(candidates, selected, reference))
        counts["n_households_2021"] = len(data.late)
        counts["n_unlinked"] = len(data.late) - len(reference)
        totals.update(counts)
        # Give the disagreements and the selections without a registered
        # link by country. Togo has 16 of the latter's 18 (GH #2748).
        countries[country] = {name: counts[name] for name in (
            "n_households_2021", "n_registered", "n_unlinked", "n_candidates",
            "n_evaluated", "n_comparisons", "n_selected_registered",
            "n_correct", "n_false_matches", "n_selected_without_reference",
        )}
    return {
        "tier": "ultra",
        "countries": countries,
        "pooled": {
            **totals,
            "precision": _rate(totals["n_correct"], totals["n_selected_registered"]),
            "false_match_share": _rate(totals["n_false_matches"], totals["n_selected_registered"]),
            "registered_candidate_recovery": _rate(totals["n_correct"], totals["n_registered_candidates"]),
            "confirmed_share_of_selections": _rate(totals["n_correct"], totals["n_unique_matched"]),
        },
    }


def audit_served_country_panel_links(country: str, *, seed: int = 2425) -> dict[str, Any]:
    """Compare registered Benin and Senegal links with a same-cluster alternative.

    Assess the current roster and, where reported, the earlier roster's
    demographics. An alternative draw is descriptive, never ground truth.
    """
    if type(country) is not str or country not in ("Benin", "Senegal"):
        raise ValueError("Expected Benin or Senegal")
    _fixed_controls(seed)
    data = _benchmark_rounds(country, full_rosters=True)
    links = _registered(country, data)
    result = evaluate_served_links(
        list(links.items()), data.baseline, data.followup,
        has_preload_demographics=country == "Senegal", seed=seed,
    )
    return {
        "country": country,
        "waves": ("2018-19", "2021-22"),
        "n_households_2018": len(data.early),
        "n_households_2021": len(data.late),
        "n_unlinked_recurring_keys": len((set(_keys(data.late)) - links.keys()) & data.baseline.keys()),
        **result,
    }


_PRIOR_NAME = re.compile(
    r"preload|precharg|2018|2019|ehcvm1|previous|prior|ancien|baseline|^old|"
    r"(?:hhid|grappe|menage|membre|ind|pid|id)(?:18|old)|s00q07f|^s21|^s01q00aa"
)


def _header_summary(names: Sequence[str]) -> dict[str, Any]:
    """Look for explicit prior-wave names. An opaque variable can escape this check."""
    normalized = [re.sub("[^a-z0-9]", "", name.lower()) for name in names]
    return {
        "n_columns": len(names),
        "has_prior_name_hint": any(_PRIOR_NAME.search(name) for name in normalized),
        "has_s00q07f1_f2": any(name.startswith("s00q07f") for name in normalized),
        "has_s01qpreload_cols": any(name.startswith("s01qpreload") for name in normalized),
        "has_s01q00aa": "s01q00aa" in normalized,
        "has_s01q00d": "s01q00d" in normalized,
        "has_hhid": "hhid" in normalized,
        "has_membres_id": "membresid" in normalized,
        "has_numind": "numind" in normalized,
    }


@_private_source_errors
def _civ_headers() -> dict[str, Any]:
    """Check the cover and all four named files using the package reader.

    categories_only omits unlabelled columns. Inspect the complete column
    index, then project only candidate fields for the structural checks.
    """
    folder = countries_root() / "CotedIvoire/2021-22/Data"
    headers = {}
    digest = hashlib.sha256()
    for stem in ("s00_me", "s01_me", "ehcvm_individu", "ehcvm_menage", "ehcvm_welfare"):
        path = folder / f"{stem}_civ2021.dta"
        with local_source_only(path):
            frame = get_dataframe(path, convert_categoricals=False)
            names = tuple(frame.columns)
            digest.update(json.dumps([path.name, names, len(frame)]).encode())
            del frame
        header = _header_summary(names)
        if header["has_hhid"]:
            frame = _projection(digest, path, _KEY_COLUMNS + ["hhid"])
            usable = frame.dropna(subset=_KEY_COLUMNS)
            composed = 100 * usable.grappe.astype(float) + usable.menage
            header["complete_components"] = len(usable) == len(frame)
            header["hhid_is_current_on_complete_rows"] = bool(
                len(usable) and usable.hhid.eq(composed).fillna(False).all()
            )
        if stem == "s01_me":
            with local_source_only(path):
                labels = get_dataframe(path, categories_only=True)
            digest.update(json.dumps(labels.get("s01q00_0", {}).get(2)).encode())
            proxy = _projection(digest, path, ["s01q00_0", "s01q00"])
            other = proxy.s01q00_0.eq(2)
            header["s01q00_follows_proxy_indicator"] = bool(
                labels.get("s01q00_0", {}).get(2) == "Autre"
                and other.any() and not other.all()
                and proxy.s01q00.notna().eq(other).all()
            )
        headers[stem] = header
    if digest.hexdigest() != _PROJECTIONS["CotedIvoire-headers"]:
        raise ValueError("Unreviewed Côte d'Ivoire header inputs")
    return headers


def audit_cotedivoire_within_cluster_recovery(
    *, n_permutations: int = 3, seed: int = 2425,
) -> dict[str, Any]:
    """Describe selection in Côte d'Ivoire. No registered destinations are available.

    PanelHH is primary. Separately allow a reported prior interview. Recheck
    collisions on that entire union, including competition between the flags.
    """
    _fixed_controls(seed, n_permutations)
    data = _benchmark_rounds("CotedIvoire")
    late = data.late
    panel = late.PanelHH.eq(1)
    interviewed_before = late.s00q07d.eq(1)
    candidates = _keys(late.loc[panel])
    expanded = _keys(late.loc[panel | interviewed_before])
    scored = _compute_best_cluster_candidates(data.baseline, data.followup, expanded)
    primary = {key: scored[key] for key in candidates}
    controls = _permutation_selection(
        data.baseline, data.followup, candidates, n_permutations=n_permutations,
        seed=seed, tiers=_TIERS,
    )
    recurring = len(set(candidates) & set(_keys(data.early)))
    # The difference from the primary screen can be very small. Withhold
    # exact selections and their complements for the overlapping pool.
    union, union_counts = _select(scored, "ultra")
    evaluated = union_counts["n_evaluated"]
    return {
        "country": "CotedIvoire",
        "waves": ("2018-19", "2021-22"),
        "headers": _civ_headers(),
        "n_cover_rows": data.cover_rows,
        "n_non_interviews": data.cover_rows - len(late),
        "n_households_2018": len(data.early),
        "n_households_2021": len(late),
        "n_grappes_2018": int(data.early.grappe.nunique()),
        "n_grappes_2021_interviewed": int(late.grappe.nunique()),
        "n_shared_grappes": len(set(data.early.grappe) & set(late.grappe)),
        "n_panel_flagged_interviewed": len(candidates),
        "n_panel_flagged_key_in_2018": recurring,
        "n_panel_flagged_new_key": len(candidates) - recurring,
        "n_nonpanel_interviewed": len(late) - len(candidates),
        "n_s00q07d_oui": int(interviewed_before.sum()),
        "n_nonpanel_s00q07d_oui": len(expanded) - len(candidates),
        "panel_or_prior_interview": {
            "n_candidates": len(expanded),
            "n_evaluated": evaluated,
            "n_comparisons": union_counts["n_comparisons"],
            "selection_percent_rounded": round(100 * len(union) / evaluated) if evaluated else None,
        },
        "tiers": {
            tier: {
                "panel_flagged": _selection_summary(primary, tier, number_split=True),
                "shuffled_clusters": controls[tier],
            }
            for tier in _TIERS
        },
    }


def _same_key_verified(ps: PairScore) -> bool:
    """Loose demographic screen (#2835's). A head of the same sex within a year is enough.

    Every pair that passes the strict screen passes this one.
    """
    return bool(
        ps.nondefault_dob_matches >= 1
        or ps.exact_year_matches >= 2
        or ps.head_match_1 >= 1
        or ps.within_1_matches >= 2
    )


def _same_key_strict_verified(ps: PairScore) -> bool:
    """Separate strict sensitivity screen with an explicit singleton exception."""
    return bool(
        ps.nondefault_dob_matches >= 1
        or ps.exact_year_matches >= 2
        or (ps.head_match_1 >= 1 and ps.within_1_matches >= 2)
        or (ps.head_match_1 >= 1 and ps.exact_year_matches >= 1 and ps.n_21 == 1)
    )


def _roster_comparisons(data: _Rounds, pairs: Iterable[tuple[_Key, _Key]]) -> dict[str, int]:
    """Household counts except the one-year maximum and its member denominator."""
    counts = Counter(dict.fromkeys((
        "n_pairs", "n_evaluated", "head_within_five", "no_member_within_two",
        "no_member_within_five", "loose_screen", "strict_screen",
        "members_within_one", "eligible_followup_members",
    ), 0))
    for current, prior in pairs:
        first, second = data.baseline.get(prior), data.followup.get(current)
        counts["n_pairs"] += 1
        if not first or not second:
            continue
        counts["n_evaluated"] += 1
        ps = score_household_pair(first, second)
        counts["head_within_five"] += ps.head_match_5
        counts["no_member_within_two"] += not max_bipartite_member_matches(first, second, year_tol=2)
        counts["no_member_within_five"] += not ps.within_5_matches
        counts["loose_screen"] += _same_key_verified(ps)
        counts["strict_screen"] += _same_key_strict_verified(ps)
        counts["members_within_one"] += max_bipartite_member_matches(first, second)
        counts["eligible_followup_members"] += len(second)
    return dict(counts)


def audit_togo_panel_linkability(
    *, n_permutations: int = 3, seed: int = 2425,
) -> dict[str, Any]:
    """Audit the #2748 links and describe the other cover indicators separately."""
    _fixed_controls(seed, n_permutations)
    data = _benchmark_rounds("Togo", togo_indicators=True)
    late = data.late
    prior = set(_keys(data.early))
    current = _keys(late)
    weights = set(_keys(late.loc[late.panel.eq(1)])) & prior
    flagged = _keys(late.loc[late.PanelHH.eq(1)])
    recurring = [key for key in flagged if key in prior]
    links = _registered("Togo", data)
    expected = {key: key for key in (weights - _TOGO_UNLINKED) | _TOGO_LINKED} | _TOGO_RELINKED
    matches_weights = links == expected
    if not matches_weights:
        raise ValueError("Togo reference disagrees with the reviewed weights rule and its named corrections")
    # Match the independent #2748 control's cover order and sorted alternatives.
    served = [(key, links[key]) for key in current if key in links]
    control = _within_cluster_control(served, data.baseline, seed)

    explicit = late.dropna(subset=["s00q07f1", "s00q07f2"])
    different = 0
    all_comparable = True
    for row in explicit.itertuples(index=False):
        key = (row.grappe, row.menage)
        pointer = (row.s00q07f1, row.s00q07f2)
        if key != pointer:
            different += 1
            # The current number need not exist at baseline. Do not score a
            # missing alternative as a household with zero matching members.
            if key not in data.followup or key not in data.baseline or pointer not in data.baseline:
                all_comparable = False

    excluded = set(recurring) - weights
    additional = sum(
        _same_key_strict_verified(score_household_pair(data.baseline[key], data.followup[key]))
        for key in excluded if key in data.baseline and key in data.followup
    )
    shuffled = _permutation_selection(
        data.baseline, data.followup, recurring, n_permutations=n_permutations, seed=seed,
    )
    return {
        "country": "Togo",
        "waves": ("2018", "2021-22"),
        "currently_serves_panel_ids": bool(links),
        "n_served_panel_ids": len(links),
        "weights_rule_matches_register": matches_weights,
        "n_households_2018": len(prior),
        "n_households_2021": len(current),
        "n_recurring_keys": len(prior.intersection(current)),
        "n_panelhh_flagged": len(flagged),
        "n_panelhh_recurring_flagged": len(recurring),
        "n_pond_panel_eq_1": int(late.panel.eq(1).sum()),
        "n_s00q07d_eq_1": int(late.s00q07d.eq(1).sum()),
        "n_cover_only_recurring": len(excluded),
        "n_weights_only_recurring": len(weights.difference(recurring)),
        "n_additional_strict_screen": additional,
        **data.status,
        "s00q07f_audit": {
            "vague1_populated": int(explicit.vague.eq(1).sum()),
            "vague2_populated": int(explicit.vague.eq(2).sum()),
            "differs_from_current_key": different,
            "all_differences_comparable": all_comparable,
        },
        "served": _roster_comparisons(data, served),
        "chance": _roster_comparisons(data, control),
        "recurring_cover": _roster_comparisons(data, ((key, key) for key in recurring)),
        "recurring_cover_ultra": match_within_clusters(data.baseline, data.followup, recurring),
        "shuffled_clusters": shuffled["ultra"],
    }


def run_all_audits(*, n_permutations: int = 3, seed: int = 2425) -> dict[str, Any]:
    """Run the four country diagnostics and the external five-panel benchmark."""
    _fixed_controls(seed, n_permutations)
    return {
        "validation": validate_registered_panels(),
        "Benin": audit_served_country_panel_links("Benin", seed=seed),
        "Senegal": audit_served_country_panel_links("Senegal", seed=seed),
        "CotedIvoire": audit_cotedivoire_within_cluster_recovery(n_permutations=n_permutations, seed=seed),
        "Togo": audit_togo_panel_linkability(n_permutations=n_permutations, seed=seed),
    }
