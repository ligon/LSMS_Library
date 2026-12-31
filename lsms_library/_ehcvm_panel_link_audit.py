"""Pre-ruling EHCVM household panel link audit for Benin, Senegal, Côte d'Ivoire & Togo (GH #2425).

This module is a read-only diagnostic answering the remaining non-ISA EHCVM questions
in GH #2425 without modifying any country configuration, crosswalk JSON, or build path:

1. **Served link verification (`Benin`, `Senegal`, `2018-19` -> `2021-22`)**:
   Audits every served link in ``Country(c).panel_ids`` using raw ``s00`` and ``s01``
   rosters, including preloaded ``s01`` rows for both current (``s01q00aa == 1``) and
   departed (``s01q00aa == 2``) members so departed 2018-19 heads/members are counted
   fairly.  Reports preloaded member-ID + demographic matches, head matches, and
   zero-member-overlap links benchmarked against a deterministic within-cluster
   random-pairing permutation baseline.
2. **Within-cluster member-matching recovery (`CotedIvoire`, `2018-19` -> `2021-22`)**:
   Reads the raw linkage fields and matches households inside each shared ``grappe``
   on their members' sex and birth date.  Counts the matches with one best candidate,
   those that keep their ``menage``, and those that do not.
3. **Linkability diagnosis (`Togo`, `2018` -> `2021-22`)**:
   Splits the ``4,366`` repeat-flagged ``(grappe, menage)`` pairs (and the sibling flag
   strata) by how well the members under the same key agree, and projects what each
   way of wiring ``panel_ids`` would link.

What these counts are not.  A match is an agreement of recorded sex and birth dates;
nobody has confirmed that the two households are the same.  The matcher keeps each
household's best candidate, so its matches agree by construction.  The comparison runs
use the wrong clusters or another household of the cluster.  They show how often the
rule fires there, not the share of matches in the right cluster that are wrong, so no
precision follows from them.  That most matched Côte d'Ivoire households have another
``menage`` fits a renumbering; it does not show that every cluster was renumbered.
The wiring options are projections under each option's rule.

No library module imports this file.
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
from scipy.optimize import linear_sum_assignment

from .country import Country
from .local_tools import get_dataframe
from .paths import countries_root

__all__ = [
    "HEAPED_MONTH_DAYS",
    "MemberRecord",
    "PairScore",
    "extract_members_from_s01",
    "max_bipartite_member_matches",
    "person_similarity_weight",
    "score_household_pair",
    "evaluate_served_links",
    "match_within_clusters",
    "mismatched_cluster_match_rate",
    "audit_served_country_panel_links",
    "audit_cotedivoire_within_cluster_recovery",
    "audit_togo_panel_linkability",
    "run_all_audits",
]

#: Calendar (month, day) pairs heavily heaped by survey date imputation in EHCVM.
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


@dataclass(frozen=True)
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


@dataclass(frozen=True)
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
        (e.g. ``2019`` so post-2018 newborns do not dilute follow-up household matching).
        Departed preloaded rows (``s01q00aa == 2``) are always kept when
        ``include_departed=True``.
    include_departed
        When False (default), drops departed preloaded rows (``s01q00aa == 2``) and
        rows missing both sex and birth year.  When True, retains departed preloaded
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
    Exact non-default full DOB ``(year, month, day)`` receives high specificity weight
    (``6.0``) relative to heaped calendar dates (``3.5``) and birth-year-only matches
    (``2.5`` exact, ``1.0`` within 1 year), with modest tie-breaking bonuses for matching
    relationship role, religion, and ethnicity.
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

    # Core conditions 1–4 from bench/ehcvm_people_search.py (margin condition 5 is checked at cluster level).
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
    pairs: Sequence[tuple[tuple[int, int], tuple[int, int]]],
    members_18: Mapping[tuple[int, int], Sequence[MemberRecord]],
    members_21_all: Mapping[tuple[int, int], Sequence[MemberRecord]],
    *,
    has_preload_demographics: bool,
    baseline_year: int = 2018,
) -> dict[str, Any]:
    """Evaluate served or chance-permuted ``(gm_21, gm_18)`` household pairs.

    ``has_preload_demographics`` False means the follow-up file carries no sex or age
    for a departed member (Benin).  What needs them is then None, not a failure.
    ``hh_head_departed_by_number`` counts households whose 2018-19 head is matched only
    by a departed member's number.
    """
    n_pairs = len(pairs)
    pre_cur_total = pre_cur_y1 = pre_cur_y5 = 0
    pre_dep_total = pre_dep_pid_present = pre_dep_demo_y5 = 0
    hh_pre_cur_match_y5 = hh_pre_all_match_y5 = 0
    hh_head_cur_match = hh_head_cur_or_dep_match = hh_head_dep_number = 0
    hh_zero_cur_y1 = hh_zero_cur_y5 = hh_zero_all_y5 = 0
    hh_zero_cur_y5_with_pid_sex = hh_zero_cur_y5_with_dep_pid = 0
    hh_zero_cur_y5_neither = 0

    for gm21, gm18 in pairs:
        m18_list = list(members_18.get(gm18, ()))
        m21_all_list = list(members_21_all.get(gm21, ()))
        m21_cur_list = [r for r in m21_all_list if r.preloaded_status != DEPARTED_MEMBER]
        m18_by_pid = {r.pid: r for r in m18_list if r.pid >= 0}

        any_cur_pre_y5 = False
        any_all_pre_y5 = False
        any_cur_pid_sex = False
        any_dep_pid_in_18 = False

        for r21 in m21_all_list:
            if r21.preloaded_status not in (STILL_MEMBER, DEPARTED_MEMBER):
                continue
            lookup_pid = r21.preload_pid if r21.preload_pid is not None else r21.pid
            r18 = m18_by_pid.get(lookup_pid)
            if r21.preloaded_status == STILL_MEMBER:
                pre_cur_total += 1
                if r18 is not None and r21.sex is not None and r18.sex == r21.sex:
                    any_cur_pid_sex = True
                    if r18.birth_year is not None and r21.birth_year is not None and abs(r21.birth_year - r18.birth_year) <= 1:
                        pre_cur_y1 += 1
                    if _age_or_birth_year_close(r18.birth_year, r18.age, r21.birth_year, r21.age, tol=5.0):
                        pre_cur_y5 += 1
                        any_cur_pre_y5 = True
                        any_all_pre_y5 = True
            else:
                pre_dep_total += 1
                if r18 is not None:
                    pre_dep_pid_present += 1
                    any_dep_pid_in_18 = True
                    if has_preload_demographics:
                        if (
                            r21.preload_sex is not None
                            and r18.sex == r21.preload_sex
                            and r21.preload_age is not None
                            and r18.age is not None
                            and abs(r21.preload_age - r18.age) <= 5.0
                        ):
                            pre_dep_demo_y5 += 1
                            any_all_pre_y5 = True

        if any_cur_pre_y5:
            hh_pre_cur_match_y5 += 1
        if any_all_pre_y5:
            hh_pre_all_match_y5 += 1

        # Head match: current 2021-22 head vs 2018-19 head, plus departed 2018-19 head check.
        heads_18 = [r for r in m18_list if r.rel == HEAD_REL]
        heads_21 = [r for r in m21_cur_list if r.rel == HEAD_REL]
        cur_head_ok = False
        if heads_18 and heads_21:
            h18, h21 = heads_18[0], heads_21[0]
            if (
                h18.sex is not None
                and h21.sex is not None
                and h18.sex == h21.sex
                and _age_or_birth_year_close(h18.birth_year, h18.age, h21.birth_year, h21.age, tol=5.0)
            ):
                cur_head_ok = True
        if cur_head_ok:
            hh_head_cur_match += 1
            hh_head_cur_or_dep_match += 1
        elif heads_18:
            h18 = heads_18[0]
            dep_head_ok = False
            for r21 in m21_all_list:
                if r21.preloaded_status != DEPARTED_MEMBER:
                    continue
                lookup_pid = r21.preload_pid if r21.preload_pid is not None else r21.pid
                if lookup_pid != h18.pid:
                    continue
                if has_preload_demographics:
                    if (
                        r21.preload_rel == HEAD_REL
                        and r21.preload_sex == h18.sex
                        and r21.preload_age is not None
                        and h18.age is not None
                        and abs(r21.preload_age - h18.age) <= 5.0
                    ):
                        dep_head_ok = True
                        break
                else:
                    hh_head_dep_number += 1
                    break
            if dep_head_ok:
                hh_head_cur_or_dep_match += 1

        # Bipartite member overlap (ignoring member numbers) for current-only and with departed preload.
        valid_18 = [r for r in m18_list if r.sex is not None and r.birth_year is not None]
        valid_21_cur = [r for r in m21_cur_list if r.sex is not None and r.birth_year is not None]
        ov_cur_y1 = max_bipartite_member_matches(valid_18, valid_21_cur, year_tol=1)
        ov_cur_y5 = max_bipartite_member_matches(valid_18, valid_21_cur, year_tol=5)
        if ov_cur_y1 == 0:
            hh_zero_cur_y1 += 1
        if ov_cur_y5 == 0:
            hh_zero_cur_y5 += 1
            if any_cur_pid_sex:
                hh_zero_cur_y5_with_pid_sex += 1
            if any_dep_pid_in_18:
                hh_zero_cur_y5_with_dep_pid += 1
            if not any_cur_pid_sex:
                hh_zero_cur_y5_neither += 1

        if has_preload_demographics:
            valid_21_all = list(valid_21_cur)
            for r21 in m21_all_list:
                if (
                    r21.preloaded_status == DEPARTED_MEMBER
                    and r21.preload_sex is not None
                    and r21.preload_age is not None
                ):
                    valid_21_all.append(
                        MemberRecord(
                            pid=r21.preload_pid if r21.preload_pid is not None else r21.pid,
                            sex=r21.preload_sex,
                            birth_year=int(round(baseline_year - r21.preload_age)),
                            age=r21.preload_age,
                            dob=None,
                            is_nondefault_dob=False,
                            rel=r21.preload_rel or 0,
                        )
                    )
            ov_all_y5 = max_bipartite_member_matches(valid_18, valid_21_all, year_tol=5)
            if ov_all_y5 == 0 and not any_all_pre_y5:
                hh_zero_all_y5 += 1

    pre_all_total = pre_cur_total + pre_dep_total
    pre_all_demo_y5 = pre_cur_y5 + pre_dep_demo_y5
    if not has_preload_demographics:
        pre_dep_demo_y5 = pre_all_demo_y5 = hh_pre_all_match_y5 = None
        hh_head_cur_or_dep_match = hh_zero_all_y5 = None

    def _rate(num: int | None, den: int) -> float | None:
        if num is None:
            return None
        return round(num / den, 6) if den > 0 else 0.0

    return {
        "n_links": n_pairs,
        "preloaded_current_total": pre_cur_total,
        "preloaded_current_pid_sex_y1": pre_cur_y1,
        "preloaded_current_pid_sex_y1_rate": _rate(pre_cur_y1, pre_cur_total),
        "preloaded_current_pid_sex_y5": pre_cur_y5,
        "preloaded_current_pid_sex_y5_rate": _rate(pre_cur_y5, pre_cur_total),
        "preloaded_departed_total": pre_dep_total,
        "preloaded_departed_pid_in_18": pre_dep_pid_present,
        "preloaded_departed_pid_in_18_rate": _rate(pre_dep_pid_present, pre_dep_total),
        "preloaded_departed_demo_y5": pre_dep_demo_y5,
        "preloaded_departed_demo_y5_rate": _rate(pre_dep_demo_y5, pre_dep_total),
        "preloaded_all_total": pre_all_total,
        "preloaded_all_demo_y5": pre_all_demo_y5,
        "preloaded_all_demo_y5_rate": _rate(pre_all_demo_y5, pre_all_total),
        "hh_with_preloaded_current_match_y5": hh_pre_cur_match_y5,
        "hh_with_preloaded_current_match_y5_rate": _rate(hh_pre_cur_match_y5, n_pairs),
        "hh_with_preloaded_all_match_y5": hh_pre_all_match_y5,
        "hh_with_preloaded_all_match_y5_rate": _rate(hh_pre_all_match_y5, n_pairs),
        "hh_head_current_match": hh_head_cur_match,
        "hh_head_current_match_rate": _rate(hh_head_cur_match, n_pairs),
        "hh_head_current_or_departed_match": hh_head_cur_or_dep_match,
        "hh_head_current_or_departed_match_rate": _rate(hh_head_cur_or_dep_match, n_pairs),
        "hh_head_departed_by_number": None if has_preload_demographics else hh_head_dep_number,
        "hh_zero_overlap_current_y1": hh_zero_cur_y1,
        "hh_zero_overlap_current_y1_rate": _rate(hh_zero_cur_y1, n_pairs),
        "hh_zero_overlap_current_y5": hh_zero_cur_y5,
        "hh_zero_overlap_current_y5_rate": _rate(hh_zero_cur_y5, n_pairs),
        "hh_zero_overlap_all_y5": hh_zero_all_y5,
        "hh_zero_overlap_all_y5_rate": _rate(hh_zero_all_y5, n_pairs),
        "hh_zero_overlap_current_y5_with_same_pid_sex": hh_zero_cur_y5_with_pid_sex,
        "hh_zero_overlap_current_y5_with_departed_pid": hh_zero_cur_y5_with_dep_pid,
        "hh_zero_overlap_current_y5_without_same_pid_sex": hh_zero_cur_y5_neither,
    }


def evaluate_served_links(
    links: Sequence[tuple[tuple[int, int], tuple[int, int]]],
    members_18: Mapping[tuple[int, int], Sequence[MemberRecord]],
    members_21_all: Mapping[tuple[int, int], Sequence[MemberRecord]],
    *,
    has_preload_demographics: bool = False,
    seed: int = 2425,
    baseline_year: int = 2018,
) -> dict[str, Any]:
    """Audit served household links against a deterministic within-cluster chance baseline."""
    sorted_links = sorted(links)
    served = _evaluate_link_set(
        sorted_links,
        members_18,
        members_21_all,
        has_preload_demographics=has_preload_demographics,
        baseline_year=baseline_year,
    )

    by_cluster_18: dict[int, list[tuple[int, int]]] = defaultdict(list)
    for gm in sorted(members_18):
        by_cluster_18[gm[0]].append(gm)

    rng = np.random.default_rng(seed)
    chance_pairs: list[tuple[tuple[int, int], tuple[int, int]]] = []
    for gm21, gm18 in sorted_links:
        others = [cand for cand in by_cluster_18.get(gm18[0], ()) if cand != gm18]
        if others:
            pick = others[int(rng.integers(len(others)))]
            chance_pairs.append((gm21, pick))

    chance = _evaluate_link_set(
        chance_pairs,
        members_18,
        members_21_all,
        has_preload_demographics=has_preload_demographics,
        baseline_year=baseline_year,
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
    """Whether the best candidate in the cluster is far enough ahead of the next one."""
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


def _compute_best_cluster_candidates(
    members_18: Mapping[tuple[int, int], Sequence[MemberRecord]],
    members_21: Mapping[tuple[int, int], Sequence[MemberRecord]],
    keys_21: Iterable[tuple[int, int]],
    *,
    cluster_remap: Mapping[int, int] | None = None,
) -> tuple[int, int, list[tuple[int, int, int, int, bool, PairScore, float, int]]]:
    """Score every ``keys_21`` household against all baseline households in its cluster once."""
    by_g18: dict[int, list[int]] = defaultdict(list)
    for g, m in sorted(members_18):
        by_g18[g].append(m)

    n_evaluated = 0
    n_ambiguous_tie = 0
    best_rows: list[tuple[int, int, int, int, bool, PairScore, float, int]] = []

    for g21, m21_id in sorted(keys_21):
        m21 = members_21.get((g21, m21_id))
        target_g = cluster_remap.get(g21) if cluster_remap is not None else g21
        cands = by_g18.get(target_g, ()) if target_g is not None else ()
        if not m21 or not cands:
            continue
        n_evaluated += 1

        scored: list[tuple[float, int, int, int, int, PairScore]] = []
        for m18_id in cands:
            ps = score_household_pair(members_18[(target_g, m18_id)], m21)
            scored.append((ps.score, ps.nondefault_dob_matches, ps.exact_year_matches, ps.within_1_matches, m18_id, ps))
        scored.sort(key=lambda x: (x[0], x[1], x[2], x[3]), reverse=True)

        best_score, _, best_ex, _, best_m18, best_ps = scored[0]
        runner_score = scored[1][0] if len(scored) > 1 else 0.0
        runner_ex = max((x[2] for x in scored[1:]), default=0)
        margin_score = round(best_score - runner_score, 6)
        margin_ex = best_ex - runner_ex

        if best_score > 0.0 and margin_score == 0.0:
            n_ambiguous_tie += 1

        same_m = (best_m18 == m21_id) if cluster_remap is None else False
        best_rows.append((g21, m21_id, target_g, best_m18, same_m, best_ps, margin_score, margin_ex))

    return n_evaluated, n_ambiguous_tie, best_rows


def _summarize_tier_from_best_rows(
    n_evaluated: int,
    n_ambiguous_tie: int,
    best_rows: Sequence[tuple[int, int, int, int, bool, PairScore, float, int]],
    *,
    tier: str,
    enforce_one_to_one: bool = True,
) -> dict[str, Any]:
    """Apply a tier predicate and 1-to-1 uniqueness filter to pre-scored cluster best rows."""
    candidates: list[dict[str, Any]] = []
    for g21, m21_id, target_g, best_m18, same_m, best_ps, margin_score, margin_ex in best_rows:
        if _passes_match_tier(best_ps, margin_score, margin_ex, tier=tier):
            candidates.append(
                {
                    "g21": g21,
                    "m21": m21_id,
                    "g18": target_g,
                    "m18": best_m18,
                    "same_menage": same_m,
                    "score": best_ps.score,
                    "margin": margin_score,
                    "nd_dob": best_ps.nondefault_dob_matches,
                    "exact_year": best_ps.exact_year_matches,
                    "within_1": best_ps.within_1_matches,
                    "head_match_1": best_ps.head_match_1,
                    "n21": best_ps.n_21,
                }
            )

    n_raw_matched = len(candidates)
    if enforce_one_to_one and candidates:
        target_counts: dict[tuple[int, int], int] = defaultdict(int)
        for row in candidates:
            target_counts[(row["g18"], row["m18"])] += 1
        unique_matches = [row for row in candidates if target_counts[(row["g18"], row["m18"])] == 1]
        n_collisions = n_raw_matched - len(unique_matches)
    else:
        unique_matches = candidates
        n_collisions = 0

    n_unique = len(unique_matches)
    n_same = sum(1 for r in unique_matches if r["same_menage"])
    n_diff = n_unique - n_same

    if n_unique >= 2:
        m21_arr = np.array([r["m21"] for r in unique_matches], dtype=float)
        m18_arr = np.array([r["m18"] for r in unique_matches], dtype=float)
        if np.std(m21_arr) > 0 and np.std(m18_arr) > 0:
            corr_menage = round(float(np.corrcoef(m21_arr, m18_arr)[0, 1]), 4)
        else:
            corr_menage = None
    else:
        corr_menage = None

    return {
        "tier": tier,
        "n_evaluated": n_evaluated,
        "n_raw_matched": n_raw_matched,
        "n_collisions_dropped": n_collisions,
        "n_unique_matched": n_unique,
        "unique_match_rate": round(n_unique / n_evaluated, 6) if n_evaluated else 0.0,
        "n_same_menage": n_same,
        "same_menage_share": round(n_same / n_unique, 6) if n_unique else 0.0,
        "n_different_menage": n_diff,
        "different_menage_share": round(n_diff / n_unique, 6) if n_unique else 0.0,
        "n_exact_score_ties": n_ambiguous_tie,
        "corr_m21_m18": corr_menage,
        "_matches": unique_matches,
    }


def match_within_clusters(
    members_18: Mapping[tuple[int, int], Sequence[MemberRecord]],
    members_21: Mapping[tuple[int, int], Sequence[MemberRecord]],
    keys_21: Iterable[tuple[int, int]],
    *,
    cluster_remap: Mapping[int, int] | None = None,
    tier: str = "ultra",
    enforce_one_to_one: bool = True,
) -> dict[str, Any]:
    """Match follow-up households to baseline households inside the same cluster.

    Parameters
    ----------
    members_18, members_21
        Mappings ``(grappe, menage) -> list[MemberRecord]`` (current, pre-cutoff members).
    keys_21
        Follow-up ``(grappe, menage)`` keys to evaluate.
    cluster_remap
        Optional derangement ``{grappe_21: grappe_18}`` used for mismatched-cluster
        comparison runs.
    tier
        One of ``'dob_anchor'``, ``'ehcvm_rule'``, ``'ultra'``, ``'high'``.
    enforce_one_to_one
        When True, any two follow-up households claiming the same baseline household
        within a cluster are treated as colliding/ambiguous and excluded from unique matches.
    """
    n_evaluated, n_ambiguous_tie, best_rows = _compute_best_cluster_candidates(
        members_18,
        members_21,
        keys_21,
        cluster_remap=cluster_remap,
    )
    return _summarize_tier_from_best_rows(
        n_evaluated,
        n_ambiguous_tie,
        best_rows,
        tier=tier,
        enforce_one_to_one=enforce_one_to_one,
    )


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


def mismatched_cluster_match_rate(
    members_18: Mapping[tuple[int, int], Sequence[MemberRecord]],
    members_21: Mapping[tuple[int, int], Sequence[MemberRecord]],
    keys_21: Iterable[tuple[int, int]],
    *,
    n_permutations: int = 3,
    seed: int = 2425,
    tier: str = "ultra",
    enforce_one_to_one: bool = True,
) -> dict[str, Any]:
    """How often the matcher fires when each cluster is paired with another one.

    Not a false-match rate for the right clusters: a wrong household there shares the
    cluster's own age structure, ethnicity and religion.
    """
    if n_permutations < 1:
        raise ValueError("n_permutations must be >= 1")
    clusters = sorted({g for g, _ in members_18})
    keys_list = sorted(keys_21)
    rng = np.random.default_rng(seed)

    counts: list[int] = []
    rates: list[float] = []
    n_eval = 0
    for _ in range(n_permutations):
        remap = _derange_clusters(clusters, rng)
        res = match_within_clusters(
            members_18,
            members_21,
            keys_list,
            cluster_remap=remap,
            tier=tier,
            enforce_one_to_one=enforce_one_to_one,
        )
        n_eval = res["n_evaluated"]
        counts.append(res["n_unique_matched"])
        rates.append(res["unique_match_rate"])

    return {
        "tier": tier,
        "n_permutations": n_permutations,
        "seed": seed,
        "n_evaluated": n_eval,
        "mismatched_match_counts": counts,
        "mean_mismatched_matches": round(float(np.mean(counts)), 2),
        "mean_mismatched_match_rate": round(float(np.mean(rates)), 6),
    }


def _strip_private_matches(result: dict[str, Any]) -> dict[str, Any]:
    """Remove per-household match records so public diagnostics carry aggregates only."""
    return {k: v for k, v in result.items() if k != "_matches"}


def _format_served_id(country: str, wave: str, g: int, m: int) -> str:
    if country == "Benin":
        base = f"{int(g)}{int(m):03d}"
        return f"E2_{base}" if wave == "2021-22" else base
    if country == "Senegal":
        return f"{int(g)}0{int(m):02d}"
    raise ValueError(f"Unsupported served-panel country: {country!r}")


def audit_served_country_panel_links(
    country: str,
    *,
    seed: int = 2425,
) -> dict[str, Any]:
    """Item 1: Audit every served ``Country(country).panel_ids`` link for Benin or Senegal."""
    if country not in ("Benin", "Senegal"):
        raise ValueError(f"Expected 'Benin' or 'Senegal', got {country!r}")

    root = countries_root()
    suffix = "ben" if country == "Benin" else "sen"
    c_obj = Country(country)
    panel_ids = c_obj.panel_ids or {}

    s00_18 = get_dataframe(root / country / "2018-19" / "Data" / f"s00_me_{suffix}2018.dta", convert_categoricals=False)
    s01_18 = get_dataframe(root / country / "2018-19" / "Data" / f"s01_me_{suffix}2018.dta", convert_categoricals=False)
    s00_21 = get_dataframe(root / country / "2021-22" / "Data" / f"s00_me_{suffix}2021.dta", convert_categoricals=True)
    s01_21 = get_dataframe(root / country / "2021-22" / "Data" / f"s01_me_{suffix}2021.dta", convert_categoricals=False)

    id18_to_gm = {
        _format_served_id(country, "2018-19", int(g), int(m)): (int(g), int(m))
        for g, m in zip(s00_18["grappe"], s00_18["menage"])
    }
    id21_to_gm = {
        _format_served_id(country, "2021-22", int(g), int(m)): (int(g), int(m))
        for g, m in zip(s00_21["grappe"], s00_21["menage"])
    }

    links: list[tuple[tuple[int, int], tuple[int, int]]] = []
    for k, v in panel_ids.items():
        w21, i21 = k.split(",", 1)
        w18, i18 = v.split(",", 1)
        if w21 == "2021-22" and w18 == "2018-19":
            links.append((id21_to_gm[i21], id18_to_gm[i18]))

    members_18 = extract_members_from_s01(s01_18, survey_year=2018, is_followup=False, include_departed=True)
    members_21_all = extract_members_from_s01(s01_21, survey_year=2021, is_followup=True, include_departed=True)
    has_preload_demo = "s01qpreload_sex" in s01_21.columns

    result = evaluate_served_links(
        links,
        members_18,
        members_21_all,
        has_preload_demographics=has_preload_demo,
        seed=seed,
        baseline_year=2018,
    )

    # Also summarize unlinked recurring-key households for pre-ruling context.
    linked_21 = {gm21 for gm21, _ in links}
    keys_18 = set(id18_to_gm.values())
    unlinked_recurring = [
        (gm21, gm21)
        for gm21 in sorted(id21_to_gm.values())
        if gm21 not in linked_21 and gm21 in keys_18
    ]
    unlinked_summary = (
        _evaluate_link_set(
            unlinked_recurring,
            members_18,
            members_21_all,
            has_preload_demographics=has_preload_demo,
            baseline_year=2018,
        )
        if unlinked_recurring
        else {"n_links": 0}
    )

    return {
        "country": country,
        "waves": ("2018-19", "2021-22"),
        "n_households_2018": len(id18_to_gm),
        "n_households_2021": len(id21_to_gm),
        "n_unlinked_recurring_keys": len(unlinked_recurring),
        "unlinked_recurring_same_key": unlinked_summary,
        **result,
    }


def audit_cotedivoire_within_cluster_recovery(
    *,
    n_permutations: int = 3,
    seed: int = 2425,
) -> dict[str, Any]:
    """Item 2: households of Côte d'Ivoire 2021-22 with one best 2018-19 match in the cluster."""
    root = countries_root()
    s00_18 = get_dataframe(root / "CotedIvoire/2018-19/Data/Menage/s00_me_CIV2018.dta", convert_categoricals=False)
    s01_18 = get_dataframe(root / "CotedIvoire/2018-19/Data/Menage/s01_me_CIV2018.dta", convert_categoricals=False)
    s00_21 = get_dataframe(root / "CotedIvoire/2021-22/Data/s00_me_civ2021.dta", convert_categoricals=True)
    s01_21 = get_dataframe(root / "CotedIvoire/2021-22/Data/s01_me_civ2021.dta", convert_categoricals=False)
    pond_21 = get_dataframe(root / "CotedIvoire/2021-22/Data/ehcvm_ponderations_civ2021.dta", convert_categoricals=False)

    keys_18 = {(int(g), int(m)) for g, m in zip(s00_18["grappe"], s00_18["menage"])}
    grappes_18 = {g for g, _ in keys_18}
    vague_18 = {(int(g), int(m)): int(v) for g, m, v in zip(s00_18["grappe"], s00_18["menage"], s00_18["vague"])}
    vague_21 = {(int(g), int(m)): int(v) for g, m, v in zip(pond_21["grappe"], pond_21["menage"], pond_21["vague"])}

    panel_21_keys = [
        (int(g), int(m))
        for g, m, p in zip(pond_21["grappe"], pond_21["menage"], pond_21["panel"])
        if int(p) == 1
    ]
    nonpanel_21_keys = [
        (int(g), int(m))
        for g, m, p in zip(pond_21["grappe"], pond_21["menage"], pond_21["panel"])
        if int(p) == 0
    ]
    q07d_map = {
        (int(g), int(m)): str(val)
        for g, m, val in zip(s00_21["grappe"], s00_21["menage"], s00_21["s00q07d"].astype("string").fillna(""))
    }

    members_18 = extract_members_from_s01(s01_18, survey_year=2018, is_followup=False)
    members_21 = extract_members_from_s01(s01_21, survey_year=2021, is_followup=True, born_cutoff=2019)

    p1_scored = _compute_best_cluster_candidates(members_18, members_21, panel_21_keys)
    p0_scored = _compute_best_cluster_candidates(members_18, members_21, nonpanel_21_keys)

    if n_permutations < 1:
        raise ValueError("n_permutations must be >= 1")
    clusters = sorted({g for g, _ in members_18})
    rng = np.random.default_rng(seed)
    perm_scored = [
        _compute_best_cluster_candidates(
            members_18,
            members_21,
            panel_21_keys,
            cluster_remap=_derange_clusters(clusters, rng),
        )
        for _ in range(n_permutations)
    ]

    tiers_report: dict[str, Any] = {}
    ultra_raw: dict[str, Any] | None = None
    for tier in ("dob_anchor", "ehcvm_rule", "ultra", "high"):
        p1_res = _summarize_tier_from_best_rows(*p1_scored, tier=tier, enforce_one_to_one=True)
        p0_res = _summarize_tier_from_best_rows(*p0_scored, tier=tier, enforce_one_to_one=True)
        if tier == "ultra":
            ultra_raw = p1_res

        perm_counts: list[int] = []
        perm_rates: list[float] = []
        perm_eval = 0
        for p_eval, p_tie, p_rows in perm_scored:
            pr = _summarize_tier_from_best_rows(p_eval, p_tie, p_rows, tier=tier, enforce_one_to_one=True)
            perm_eval = pr["n_evaluated"]
            perm_counts.append(pr["n_unique_matched"])
            perm_rates.append(pr["unique_match_rate"])
        perm_res = {
            "tier": tier,
            "n_permutations": n_permutations,
            "seed": seed,
            "n_evaluated": perm_eval,
            "mismatched_match_counts": perm_counts,
            "mean_mismatched_matches": round(float(np.mean(perm_counts)), 2),
            "mean_mismatched_match_rate": round(float(np.mean(perm_rates)), 6),
        }

        vague_agree = sum(
            1
            for row in p1_res["_matches"]
            if vague_18.get((row["g18"], row["m18"])) == vague_21.get((row["g21"], row["m21"]))
        )
        p0_q07d_oui = sum(
            1
            for row in p0_res["_matches"]
            if q07d_map.get((row["g21"], row["m21"])) == "Oui"
        )
        n_u = p1_res["n_unique_matched"]
        # Descriptive: matches here beyond the count in mismatched clusters. Not a precision.
        excess = round(max(0.0, 1.0 - perm_res["mean_mismatched_matches"] / n_u), 6) if n_u else 0.0
        tiers_report[tier] = {
            "panel_flagged": {
                **_strip_private_matches(p1_res),
                "vague_agree": vague_agree,
                "vague_agree_rate": round(vague_agree / n_u, 6) if n_u else 0.0,
                "excess_over_mismatched_share": excess,
            },
            "nonpanel_control": {
                **_strip_private_matches(p0_res),
                "n_s00q07d_oui": p0_q07d_oui,
            },
            "mismatched_clusters": perm_res,
        }

    # Size breakdown under the primary 'ultra' tier.
    assert ultra_raw is not None
    matched_keys = {(r["g21"], r["m21"]) for r in ultra_raw["_matches"]}
    size_buckets = {"1": [0, 0], "2": [0, 0], "3-4": [0, 0], "5+": [0, 0]}
    for k in panel_21_keys:
        sz = len(members_21.get(k, ()))
        if sz == 0:
            continue
        bucket = "1" if sz == 1 else ("2" if sz == 2 else ("3-4" if sz <= 4 else "5+"))
        size_buckets[bucket][1] += 1
        if k in matched_keys:
            size_buckets[bucket][0] += 1

    return {
        "country": "CotedIvoire",
        "waves": ("2018-19", "2021-22"),
        "raw_linkage_fields": {
            "s00_2021_total_rows": int(len(s00_21)),
            "s00_2021_non_interview_rows": int((s00_21["s00q08"].astype("string") == "Non rempli").sum()),
            "s00_2021_interviewed_rows": int(len(pond_21)),
            "has_s00q07f1_f2": bool("s00q07f1" in s00_21.columns or "s00q07f2" in s00_21.columns),
            "has_s01q00aa": bool("s01q00aa" in s01_21.columns),
            "has_s01q00d": bool("s01q00d" in s01_21.columns),
            "has_s01qpreload_cols": any(c.startswith("s01qpreload") for c in s01_21.columns),
            "s01_2018_birth_year_populated": int(pd.to_numeric(s01_18["s01q03c"], errors="coerce").between(1900, 2018).sum()),
            "s01_2018_total_rows": int(len(s01_18)),
            "s01_2021_birth_year_populated": int(pd.to_numeric(s01_21["s01q03c"], errors="coerce").between(1900, 2021).sum()),
            "s01_2021_total_rows": int(len(s01_21)),
        },
        "n_grappes_2018": len(grappes_18),
        "n_grappes_2021_interviewed": int(pond_21["grappe"].nunique()),
        "n_shared_grappes": len(grappes_18 & set(pond_21["grappe"].astype(int))),
        "n_households_2018": len(keys_18),
        "n_panel_flagged_interviewed": len(panel_21_keys),
        "n_panel_flagged_key_in_2018": sum(1 for k in panel_21_keys if k in keys_18),
        "n_panel_flagged_new_key": sum(1 for k in panel_21_keys if k not in keys_18),
        "n_nonpanel_interviewed": len(nonpanel_21_keys),
        "n_nonpanel_s00q07d_oui": sum(1 for k in nonpanel_21_keys if q07d_map.get(k) == "Oui"),
        "tiers": tiers_report,
        "ultra_by_pre2019_size": {
            b: {"matched": m, "total": t, "rate": round(m / t, 6) if t else 0.0}
            for b, (m, t) in size_buckets.items()
        },
    }


def _same_key_matched(ps: PairScore) -> bool:
    """A non-default birth date, two exact birth years, two within a year, or the head alone.

    The head counts among ``within_1_matches``, so a head of the same sex born within a
    year is enough by itself.
    """
    return bool(
        ps.nondefault_dob_matches >= 1
        or ps.exact_year_matches >= 2
        or ps.head_match_1 >= 1
        or ps.within_1_matches >= 2
    )


def _same_key_strict_matched(ps: PairScore) -> bool:
    """As :func:`_same_key_matched`, but the head needs one other member within a year.

    A one-person follow-up household passes on the head's exact birth year.
    """
    return bool(
        ps.nondefault_dob_matches >= 1
        or ps.exact_year_matches >= 2
        or (ps.head_match_1 >= 1 and ps.within_1_matches >= 2)
        or (ps.head_match_1 >= 1 and ps.exact_year_matches >= 1 and ps.n_21 == 1)
    )


def audit_togo_panel_linkability(
    *,
    n_permutations: int = 3,
    seed: int = 2425,
) -> dict[str, Any]:
    """Item 3: how well Togo's 2018 and 2021-22 households agree under each panel flag."""
    root = countries_root()
    s00_18 = get_dataframe(root / "Togo/2018/Data1/s00_me_tgo2018.dta", convert_categoricals=False)
    s01_18 = get_dataframe(root / "Togo/2018/Data1/s01_me_tgo2018.dta", convert_categoricals=False)
    s00_21 = get_dataframe(root / "Togo/2021-22/Data/s00_me_tgo2021.dta", convert_categoricals=True)
    s01_21_num = get_dataframe(root / "Togo/2021-22/Data/s01_me_tgo2021.dta", convert_categoricals=False)
    s01_21_cat = get_dataframe(root / "Togo/2021-22/Data/s01_me_tgo2021.dta", convert_categoricals=True)
    pond_21 = get_dataframe(root / "Togo/2021-22/Data/ehcvm_ponderations_tgo2021.dta", convert_categoricals=False)

    members_18 = extract_members_from_s01(s01_18, survey_year=2018, is_followup=False)
    members_21 = extract_members_from_s01(s01_21_num, survey_year=2021, is_followup=True, born_cutoff=2019)
    keys_18 = {(int(g), int(m)) for g, m in zip(s00_18["grappe"], s00_18["menage"])}

    meta = s00_21.merge(pond_21[["grappe", "menage", "panel"]], on=["grappe", "menage"], how="left")
    meta["in18"] = [(int(g), int(m)) in keys_18 for g, m in zip(meta["grappe"], meta["menage"])]

    oublie_counts = (
        s01_21_cat["s01q00d"].astype("string").eq("Oublié ( e )")
        .groupby([s01_21_cat["grappe"].astype(int), s01_21_cat["menage"].astype(int)])
        .sum()
        .to_dict()
    )

    # Evaluate s00q07f1/f2 coverage and disagreements
    has_f = meta["s00q07f1"].notna() & meta["s00q07f2"].notna()
    v1_f = int((has_f & (meta["vague"] == 1)).sum())
    v2_f = int((has_f & (meta["vague"] == 2)).sum())
    diff_f = meta[has_f & ((meta["s00q07f1"] != meta["grappe"]) | (meta["s00q07f2"] != meta["menage"]))]
    f_cur_better = f_target_better = f_tie = 0
    for row in diff_f.itertuples(index=False):
        g, m = int(row.grappe), int(row.menage)
        fg, fm = int(row.s00q07f1), int(row.s00q07f2)
        m21 = members_21.get((g, m), ())
        mc = max_bipartite_member_matches(members_18.get((g, m), ()), m21, year_tol=1)
        mf = max_bipartite_member_matches(members_18.get((fg, fm), ()), m21, year_tol=1)
        if mc > mf:
            f_cur_better += 1
        elif mf > mc:
            f_target_better += 1
        else:
            f_tie += 1

    # Run within-cluster ultra matcher across all 6,462 households
    all_keys_21 = [(int(g), int(m)) for g, m in zip(meta["grappe"], meta["menage"])]
    ultra_all = match_within_clusters(members_18, members_21, all_keys_21, tier="ultra", enforce_one_to_one=True)
    ultra_by_k = {(r["g21"], r["m21"]): r for r in ultra_all["_matches"]}

    # Breakdown across the 6 (PanelHH, pond.panel, in18) strata
    strata_defs = [
        ("panelhh_panel_pond1_in18", (meta["PanelHH"].astype("string") == "Ménage panel") & (meta["panel"] == 1) & meta["in18"]),
        ("panelhh_panel_pond2_in18", (meta["PanelHH"].astype("string") == "Ménage panel") & (meta["panel"] == 2) & meta["in18"]),
        ("panelhh_nonpanel_pond1_in18", (meta["PanelHH"].astype("string") == "Ménage non-panel") & (meta["panel"] == 1) & meta["in18"]),
        ("panelhh_nonpanel_pond2_in18", (meta["PanelHH"].astype("string") == "Ménage non-panel") & (meta["panel"] == 2) & meta["in18"]),
        ("panelhh_panel_new_key", (meta["PanelHH"].astype("string") == "Ménage panel") & ~meta["in18"]),
        ("panelhh_nonpanel_new_key", (meta["PanelHH"].astype("string") == "Ménage non-panel") & ~meta["in18"]),
    ]

    strata_summary: dict[str, Any] = {}
    for label, mask in strata_defs:
        sub = meta[mask]
        n = int(len(sub))
        same_head5 = same_w1_half = same_ver = same_strict = same_zero5 = 0
        head_was_nonhead = 0
        ultra_same = ultra_diff = with_oublie = 0
        for row in sub.itertuples(index=False):
            k = (int(row.grappe), int(row.menage))
            if oublie_counts.get(k, 0) > 0:
                with_oublie += 1
            m21 = members_21.get(k, ())
            if row.in18 and m21:
                m18 = members_18.get(k, ())
                ps = score_household_pair(m18, m21)
                if ps.head_match_5 >= 1:
                    same_head5 += 1
                else:
                    h21 = [r for r in m21 if r.rel == HEAD_REL]
                    nonh18 = [r for r in m18 if r.rel != HEAD_REL]
                    if h21 and nonh18 and max_bipartite_member_matches(nonh18, h21, year_tol=2) >= 1:
                        head_was_nonhead += 1
                if ps.within_1_matches >= 1 and 2 * ps.within_1_matches >= min(ps.n_18, ps.n_21):
                    same_w1_half += 1
                if _same_key_matched(ps):
                    same_ver += 1
                if _same_key_strict_matched(ps):
                    same_strict += 1
                if ps.within_5_matches == 0:
                    same_zero5 += 1
            um = ultra_by_k.get(k)
            if um is not None:
                if um["same_menage"]:
                    ultra_same += 1
                else:
                    ultra_diff += 1

        strata_summary[label] = {
            "n_households": n,
            "with_s01q00d_oublie": with_oublie,
            "same_key_head_match_y5": same_head5,
            "same_key_head_match_y5_rate": round(same_head5 / n, 6) if n else 0.0,
            "same_key_head_was_2018_nonhead": head_was_nonhead,
            "same_key_within1_half_roster": same_w1_half,
            "same_key_within1_half_roster_rate": round(same_w1_half / n, 6) if n else 0.0,
            "same_key_member_matched": same_ver,
            "same_key_member_matched_rate": round(same_ver / n, 6) if n else 0.0,
            "same_key_strict_matched": same_strict,
            "same_key_strict_matched_rate": round(same_strict / n, 6) if n else 0.0,
            "same_key_zero_overlap_y5": same_zero5,
            "same_key_zero_overlap_y5_rate": round(same_zero5 / n, 6) if n else 0.0,
            "ultra_within_cluster_same_menage": ultra_same,
            "ultra_within_cluster_diff_menage": ultra_diff,
        }

    # Aggregate 4,366 repeat-flagged (PanelHH == 'Ménage panel' & in18) summary + chance baselines
    repeat_4366_keys = [
        (int(r.grappe), int(r.menage))
        for r in meta[(meta["PanelHH"].astype("string") == "Ménage panel") & meta["in18"]].itertuples(index=False)
    ]
    by_g18: dict[int, list[int]] = defaultdict(list)
    for g, m in sorted(members_18):
        by_g18[g].append(m)

    rng = np.random.default_rng(seed)
    ch_n = ch_head5 = ch_ver = ch_strict = ch_zero5 = 0
    for g, m in repeat_4366_keys:
        others = [om for om in by_g18.get(g, ()) if om != m]
        m21 = members_21.get((g, m), ())
        if not others or not m21:
            continue
        om = others[int(rng.integers(len(others)))]
        ps = score_household_pair(members_18[(g, om)], m21)
        ch_n += 1
        if ps.head_match_5 >= 1:
            ch_head5 += 1
        if _same_key_matched(ps):
            ch_ver += 1
        if _same_key_strict_matched(ps):
            ch_strict += 1
        if ps.within_5_matches == 0:
            ch_zero5 += 1

    perm_ultra = mismatched_cluster_match_rate(
        members_18,
        members_21,
        repeat_4366_keys,
        n_permutations=n_permutations,
        seed=seed,
        tier="ultra",
        enforce_one_to_one=True,
    )

    s_p1 = strata_summary["panelhh_panel_pond1_in18"]
    s_p2 = strata_summary["panelhh_panel_pond2_in18"]
    s_np1 = strata_summary["panelhh_nonpanel_pond1_in18"]
    n_4366 = s_p1["n_households"] + s_p2["n_households"]
    n_pond1 = s_p1["n_households"] + s_np1["n_households"]

    # Projections: links each rule would make. The chance figures assume that a wrong
    # link agrees as often as another household of the same cluster does.
    wiring_options = {
        "pond_panel_eq_1": {
            "n_links": n_pond1,
            "same_key_head_match_y5_rate": round((s_p1["same_key_head_match_y5"] + s_np1["same_key_head_match_y5"]) / n_pond1, 6),
            "same_key_member_matched": s_p1["same_key_member_matched"] + s_np1["same_key_member_matched"],
            "same_key_member_matched_rate": round((s_p1["same_key_member_matched"] + s_np1["same_key_member_matched"]) / n_pond1, 6),
            "same_key_strict_matched": s_p1["same_key_strict_matched"] + s_np1["same_key_strict_matched"],
            "same_key_strict_matched_rate": round((s_p1["same_key_strict_matched"] + s_np1["same_key_strict_matched"]) / n_pond1, 6),
            "same_key_zero_overlap_y5": s_p1["same_key_zero_overlap_y5"] + s_np1["same_key_zero_overlap_y5"],
            "same_key_zero_overlap_y5_rate": round((s_p1["same_key_zero_overlap_y5"] + s_np1["same_key_zero_overlap_y5"]) / n_pond1, 6),
        },
        "panelhh_recurring_4366": {
            "n_links": n_4366,
            "same_key_head_match_y5_rate": round((s_p1["same_key_head_match_y5"] + s_p2["same_key_head_match_y5"]) / n_4366, 6),
            "same_key_member_matched": s_p1["same_key_member_matched"] + s_p2["same_key_member_matched"],
            "same_key_member_matched_rate": round((s_p1["same_key_member_matched"] + s_p2["same_key_member_matched"]) / n_4366, 6),
            "same_key_strict_matched": s_p1["same_key_strict_matched"] + s_p2["same_key_strict_matched"],
            "same_key_strict_matched_rate": round((s_p1["same_key_strict_matched"] + s_p2["same_key_strict_matched"]) / n_4366, 6),
            "same_key_zero_overlap_y5": s_p1["same_key_zero_overlap_y5"] + s_p2["same_key_zero_overlap_y5"],
            "same_key_zero_overlap_y5_rate": round((s_p1["same_key_zero_overlap_y5"] + s_p2["same_key_zero_overlap_y5"]) / n_4366, 6),
        },
        "pond_panel_eq_1_plus_strict_matched_431": {
            "n_links": n_pond1 + s_p2["same_key_strict_matched"],
            "added_from_431": s_p2["same_key_strict_matched"],
            "other_household_strict_rate": round(ch_strict / ch_n, 6) if ch_n else 0.0,
            "projected_chance_added_from_431": round((ch_strict / ch_n) * s_p2["n_households"], 1) if ch_n else 0.0,
        },
        "strict_member_matched_flagged_union": {
            "n_links": s_p1["same_key_strict_matched"] + s_p2["same_key_strict_matched"] + s_np1["same_key_strict_matched"],
            "pool_size": n_pond1 + s_p2["n_households"],
            "other_household_strict_rate": round(ch_strict / ch_n, 6) if ch_n else 0.0,
        },
    }

    return {
        "country": "Togo",
        "waves": ("2018", "2021-22"),
        "currently_serves_panel_ids": bool(Country("Togo").panel_ids),
        "n_households_2018": len(keys_18),
        "n_households_2021": int(len(meta)),
        "n_recurring_keys": int(meta["in18"].sum()),
        "n_panelhh_flagged": int((meta["PanelHH"].astype("string") == "Ménage panel").sum()),
        "n_panelhh_recurring_flagged": n_4366,
        "n_pond_panel_eq_1": n_pond1,
        "n_s00q07d_eq_1": int((pd.to_numeric(meta["s00q07d"], errors="coerce") == 1).sum()),
        "s01q00aa_nonnull_rows": int(s01_21_num["s01q00aa"].notna().sum()) if "s01q00aa" in s01_21_num.columns else 0,
        "s01_2021_total_rows": int(len(s01_21_num)),
        "s01q00d_oublie_rows": int(s01_21_cat["s01q00d"].astype("string").eq("Oublié ( e )").sum()),
        "s01q00d_nouveau_rows": int(s01_21_cat["s01q00d"].astype("string").eq("Nouveau membre").sum()),
        "s00q07f_audit": {
            "vague1_populated": v1_f,
            "vague2_populated": v2_f,
            "total_populated": v1_f + v2_f,
            "differs_from_current_key": int(len(diff_f)),
            "current_key_more_w1_matches": f_cur_better,
            "s00q07f_more_w1_matches": f_target_better,
            "ties": f_tie,
        },
        "strata": strata_summary,
        "same_key_chance_baseline": {
            "n_evaluated": ch_n,
            "head_match_y5_rate": round(ch_head5 / ch_n, 6) if ch_n else 0.0,
            "member_matched_rate": round(ch_ver / ch_n, 6) if ch_n else 0.0,
            "strict_matched_rate": round(ch_strict / ch_n, 6) if ch_n else 0.0,
            "zero_overlap_y5_rate": round(ch_zero5 / ch_n, 6) if ch_n else 0.0,
        },
        "ultra_mismatched_clusters": perm_ultra,
        "wiring_options": wiring_options,
    }


def run_all_audits(
    *,
    n_permutations: int = 3,
    seed: int = 2425,
) -> dict[str, Any]:
    """Run the full 4-country pre-ruling EHCVM panel link audit."""
    return {
        "Benin": audit_served_country_panel_links("Benin", seed=seed),
        "Senegal": audit_served_country_panel_links("Senegal", seed=seed),
        "CotedIvoire": audit_cotedivoire_within_cluster_recovery(n_permutations=n_permutations, seed=seed),
        "Togo": audit_togo_panel_linkability(n_permutations=n_permutations, seed=seed),
    }
