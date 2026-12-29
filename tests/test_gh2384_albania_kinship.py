"""Albania 2002-2012 household_roster kinship audit (GH #2384).

Verifies that:
1. ``Country("Albania").household_roster()`` continues to serve native
   ``Relationship`` codes and their canonical Kroeber tuples
   ``(Generation, Distance, Affinity)`` untouched (no silent recoding of
   filed niece/nephew rows into grandchildren).
2. The parent-link classification reproduces the exact empirical counts in
   GH #2384 (23/66 in 2005, 109/138 in 2008, 405/451 in 2012; 537 total)
   plus the panel waves (9/26 in 2003, 7/23 in 2004; 553 across all five
   parent-linked waves) and the 2002 age-gap & 2002->2003->2004 panel-switch
   evidence when Albania's L1 blobs are present locally.
"""
from __future__ import annotations

from collections import Counter
from pathlib import Path

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root, data_root


CHILD_PARENTS = frozenset({"child", "child_in_law"})
SIBLING_PARENTS = frozenset({"sibling", "sibling_in_law"})
HEAD_PARENTS = frozenset({"head", "spouse_partner"})


def normalize_albania_relationship(label) -> str | None:
    """Fold Albania's wave-specific English relationship strings to coarse kinship roles."""
    if pd.isna(label):
        return None
    text = str(label).strip().lower()
    if text == "head":
        return "head"
    if "spouse" in text or "partner" in text:
        return "spouse_partner"
    if "child" in text and "grand" not in text:
        return "child"
    if "grandchild" in text:
        return "grandchild"
    if "niece" in text or "nephew" in text:
        return "niece_nephew"
    if "son" in text or "daug" in text:
        return "child_in_law"
    if "brother" in text or "sister" in text:
        return "sibling_in_law" if ("in-law" in text or "in law" in text) else "sibling"
    if "grandfather" in text or "grandmother" in text:
        return "grandparent"
    if "father" in text or "mother" in text:
        return "parent_in_law" if ("in-law" in text or "in law" in text) else "parent"
    if "other" in text:
        return "other_relative"
    if "not related" in text:
        return "not_related"
    return f"other:{text}"


def classify_niece_nephew_parents(
    df: pd.DataFrame,
    *,
    hh_col: str = "hh_key",
    pid_col: str = "pid",
    rel_col: str = "rel",
    mother_col: str = "mother_pid",
    father_col: str = "father_pid",
) -> dict[str, int]:
    """Classify every ``niece_nephew`` row by its in-household parent relationships.

    A row is counted under ``child_or_inlaw_parent`` iff at least one
    in-household parent is the head's ``child`` or ``child_in_law`` AND neither
    in-household parent is the head's ``sibling`` or ``sibling_in_law``.  The
    sibling guard prevents a brother's wife miscoded as ``child_in_law``
    (Albanian *nuse*, 4 rows in 2005) from being misclassified as a grandchild.
    """
    lookup = (
        df.dropna(subset=[pid_col, rel_col])
        .drop_duplicates(subset=[hh_col, pid_col])
        .set_index([hh_col, pid_col])[rel_col]
        .to_dict()
    )
    sub = df[df[rel_col] == "niece_nephew"]
    counts: Counter[str] = Counter()
    for hh_key, mom, dad in zip(sub[hh_col], sub[mother_col], sub[father_col]):
        parent_rels: set[str] = set()
        for parent_pid in (mom, dad):
            if pd.notna(parent_pid):
                role = lookup.get((hh_key, parent_pid))
                if role is not None and pd.notna(role):
                    parent_rels.add(str(role))
        if not parent_rels:
            counts["no_in_hh_parent"] += 1
        elif parent_rels & SIBLING_PARENTS:
            counts["sibling_or_inlaw_parent"] += 1
        elif parent_rels & CHILD_PARENTS:
            counts["child_or_inlaw_parent"] += 1
        elif parent_rels & HEAD_PARENTS:
            counts["head_or_spouse_parent"] += 1
        else:
            counts["other_in_hh_parent"] += 1
    return {
        "total": len(sub),
        "child_or_inlaw_parent": counts["child_or_inlaw_parent"],
        "sibling_or_inlaw_parent": counts["sibling_or_inlaw_parent"],
        "head_or_spouse_parent": counts["head_or_spouse_parent"],
        "other_in_hh_parent": counts["other_in_hh_parent"],
        "no_in_hh_parent": counts["no_in_hh_parent"],
    }


def _albania_roster_blobs_available(rel_paths: tuple[str, ...]) -> bool:
    alb = Path(countries_root()) / "Albania"
    cache = Path(data_root()) / "dvc-cache"
    for rel in rel_paths:
        dvc = alb / f"{rel}.dvc"
        if not dvc.is_file():
            return False
        md5 = yaml.safe_load(dvc.read_text(encoding="utf-8"))["outs"][0]["md5"]
        if not (cache / md5[:2] / md5[2:]).is_file():
            return False
    return True


def test_parent_link_classification_synthetic():
    """Unit test covering child/in-law, sibling, brother-plus-nuse, head, and absent parents."""
    synthetic = pd.DataFrame([
        # Household A: grandchild miscoded as niece_nephew (parents are child + child_in_law)
        ("A", 1, "head", pd.NA, pd.NA),
        ("A", 2, "child", 1, pd.NA),
        ("A", 3, "child_in_law", pd.NA, pd.NA),
        ("A", 4, "niece_nephew", 3, 2),
        # Also a properly coded grandchild (must not be counted in niece_nephew totals)
        ("A", 5, "grandchild", 3, 2),
        # Household B: niece_nephew whose sole in-HH parent is child_in_law
        ("B", 1, "head", pd.NA, pd.NA),
        ("B", 2, "child_in_law", pd.NA, pd.NA),
        ("B", 3, "niece_nephew", 2, pd.NA),
        # Household C: genuine niece_nephew (parents are sibling + sibling_in_law)
        ("C", 1, "head", pd.NA, pd.NA),
        ("C", 2, "sibling", pd.NA, pd.NA),
        ("C", 3, "sibling_in_law", pd.NA, pd.NA),
        ("C", 4, "niece_nephew", 3, 2),
        # Household D: genuine niece_nephew whose mother is miscoded child_in_law (nuse)
        # while father is sibling -- must classify as sibling_or_inlaw_parent, NOT grandchild!
        ("D", 1, "head", pd.NA, pd.NA),
        ("D", 2, "sibling", pd.NA, pd.NA),
        ("D", 3, "child_in_law", pd.NA, pd.NA),
        ("D", 4, "niece_nephew", 3, 2),
        # Household E: niece_nephew with head parent and one with no in-HH parent
        ("E", 1, "head", pd.NA, pd.NA),
        ("E", 2, "niece_nephew", 1, pd.NA),
        ("E", 3, "niece_nephew", pd.NA, pd.NA),
        # Household F: niece_nephew with other_relative parent
        ("F", 1, "head", pd.NA, pd.NA),
        ("F", 2, "other_relative", pd.NA, pd.NA),
        ("F", 3, "niece_nephew", 2, pd.NA),
    ], columns=["hh_key", "pid", "rel", "mother_pid", "father_pid"])

    result = classify_niece_nephew_parents(synthetic)
    assert result == {
        "total": 7,
        "child_or_inlaw_parent": 2,
        "sibling_or_inlaw_parent": 2,
        "head_or_spouse_parent": 1,
        "other_in_hh_parent": 1,
        "no_in_hh_parent": 1,
    }


def test_albania_household_roster_preserves_native_kinship_codes():
    """Served household_roster keeps native Grandchild & Niece/Nephew labels and Kroeber tuples."""
    required_files = (
        "2002/Data/hhroster_cl.dta",
        "2003/Data/w2_roster_all.dta",
        "2004/Data/w3_roster_all.dta",
        "2005/Data/household_rosterA_cl.dta",
        "2008/Data/Modul_1A_household_roster.sav",
        "2012/Data/Modul_1A_householdroster.sav",
    )
    if not _albania_roster_blobs_available(required_files):
        pytest.skip("Albania L1 household_roster blobs not present in local cache")

    roster = ll.Country("Albania", preload_panel_ids=False).household_roster()

    expected = {
        "2002": (16521, "Grandchild", 919, "Niece / Nephew", 217),
        "2003": (8679, "Grandchild", 497, "Niece/Nephew", 26),
        "2004": (8025, "grandchild", 504, "niece - nephew", 23),
        "2005": (17302, "Grandchild", 973, "Niece/Nephew", 66),
        "2008": (14869, "grandchild", 732, "niece/nephew", 138),
        "2012": (25335, "Grandchild", 784, "Niece/Nephew", 451),
    }
    assert set(roster.index.get_level_values("t").unique()) == set(expected)

    for wave, (n_rows, gc_label, n_gc, nn_label, n_nn) in expected.items():
        sub = roster.xs(wave, level="t")
        assert len(sub) == n_rows

        gc = sub[sub["Relationship"] == gc_label]
        assert len(gc) == n_gc
        assert (gc["Generation"] == -2).all()
        assert (gc["Distance"] == 0).all()
        assert (gc["Affinity"] == "consanguineal").all()

        nn = sub[sub["Relationship"] == nn_label]
        assert len(nn) == n_nn
        assert (nn["Generation"] == -1).all()
        assert (nn["Distance"] == 1).all()
        assert (nn["Affinity"] == "consanguineal").all()


def test_albania_parent_linked_niece_nephew_counts():
    """Pin exact GH #2384 parent-linked niece/nephew counts for 2003-2012."""
    wave_specs = {
        "2003": ("2003/Data/w2_roster_all.dta", ["BHID"], "BPNO", "B1_Q17", "B1_Q22", "B1_Q24"),
        "2004": ("2004/Data/w3_roster_all.dta", ["chid"], "cpno", "m1_q16", "m1_q21", "m1_q23"),
        "2005": ("2005/Data/household_rosterA_cl.dta", ["m0_q00", "m0_q01"], "m1a_q00", "m1a_q03", "m1a_q12", "m1a_q18"),
        "2008": ("2008/Data/Modul_1A_household_roster.sav", ["psu", "hh"], "id", "m1a_q03", "m1a_q12", "m1a_q18"),
        "2012": ("2012/Data/Modul_1A_householdroster.sav", ["hhid"], "idcode", "m1a_q03", "m1a_q12", "m1a_q18"),
    }
    if not _albania_roster_blobs_available(tuple(s[0] for s in wave_specs.values())):
        pytest.skip("Albania L1 roster blobs (2003-2012) not present in local cache")

    alb = Path(countries_root()) / "Albania"
    observed = {}
    for wave, (rel_path, hh_cols, pid_col, rel_col, mom_col, dad_col) in wave_specs.items():
        path = alb / rel_path
        if path.suffix.lower() == ".dta":
            df_num = get_dataframe(
                path,
                convert_categoricals=False,
                columns=[*hh_cols, pid_col, mom_col, dad_col],
            )
            df_cat = get_dataframe(path, convert_categoricals=True, columns=[rel_col])
        else:
            df_num = get_dataframe(path, convert_categoricals=False)
            df_cat = get_dataframe(path, convert_categoricals=True)
        work = pd.DataFrame({
            "hh_key": df_num[hh_cols].astype(str).agg("-".join, axis=1),
            "pid": pd.to_numeric(df_num[pid_col], errors="coerce"),
            "rel": df_cat[rel_col].map(normalize_albania_relationship),
            "mother_pid": pd.to_numeric(df_num[mom_col], errors="coerce"),
            "father_pid": pd.to_numeric(df_num[dad_col], errors="coerce"),
        })
        observed[wave] = classify_niece_nephew_parents(work)

    assert observed["2003"] == {
        "total": 26,
        "child_or_inlaw_parent": 9,
        "sibling_or_inlaw_parent": 14,
        "head_or_spouse_parent": 0,
        "other_in_hh_parent": 0,
        "no_in_hh_parent": 3,
    }
    assert observed["2004"] == {
        "total": 23,
        "child_or_inlaw_parent": 7,
        "sibling_or_inlaw_parent": 11,
        "head_or_spouse_parent": 0,
        "other_in_hh_parent": 0,
        "no_in_hh_parent": 5,
    }
    assert observed["2005"] == {
        "total": 66,
        "child_or_inlaw_parent": 23,
        "sibling_or_inlaw_parent": 34,
        "head_or_spouse_parent": 0,
        "other_in_hh_parent": 2,
        "no_in_hh_parent": 7,
    }
    assert observed["2008"] == {
        "total": 138,
        "child_or_inlaw_parent": 109,
        "sibling_or_inlaw_parent": 22,
        "head_or_spouse_parent": 0,
        "other_in_hh_parent": 0,
        "no_in_hh_parent": 7,
    }
    assert observed["2012"] == {
        "total": 451,
        "child_or_inlaw_parent": 405,
        "sibling_or_inlaw_parent": 20,
        "head_or_spouse_parent": 16,
        "other_in_hh_parent": 2,
        "no_in_hh_parent": 8,
    }

    # Issue #2384 headline totals: 23 + 109 + 405 = 537 (2005/2008/2012);
    # adding 2003 (9) + 2004 (7) yields 553 across all five parent-linked waves.
    assert sum(observed[w]["child_or_inlaw_parent"] for w in ("2005", "2008", "2012")) == 537
    assert sum(observed[w]["child_or_inlaw_parent"] for w in ("2003", "2004", "2005", "2008", "2012")) == 553


def test_albania_2002_age_gap_and_panel_switch():
    """Pin 2002 age-gap count (186/217 > 45 yr younger than head) and 2002->2003->2004 switch."""
    required_files = (
        "2002/Data/hhroster_cl.dta",
        "2003/Data/w2_roster_all.dta",
        "2003/Data/w2_hh_all.dta",
        "2004/Data/w3_roster_all.dta",
    )
    if not _albania_roster_blobs_available(required_files):
        pytest.skip("Albania 2002-2004 L1 blobs not present in local cache")

    alb = Path(countries_root()) / "Albania"

    # 2002 has no mother/father line numbers in hhroster_cl.dta (Module 1 ends at m1_q12).
    r02_cat = get_dataframe(alb / "2002/Data/hhroster_cl.dta", convert_categoricals=True)
    m1_cols = [c for c in r02_cat.columns if c.startswith("m1_")]
    assert not any("mother" in c.lower() or "father" in c.lower() for c in m1_cols)
    assert len(m1_cols) == 15  # m1_q00 through m1_q12 (with d/m/y and y/m splits)

    r02_num = get_dataframe(
        alb / "2002/Data/hhroster_cl.dta",
        convert_categoricals=False,
        columns=["psu", "hh", "m1_q00", "m1_q04y", "m1_q05y"],
    )
    p02 = pd.DataFrame({
        "psu": pd.to_numeric(r02_num["psu"], errors="coerce"),
        "hh": pd.to_numeric(r02_num["hh"], errors="coerce"),
        "line": pd.to_numeric(r02_num["m1_q00"], errors="coerce"),
        "rel02": r02_cat["m1_q03"].map(normalize_albania_relationship),
        "sex02": r02_cat["m1_q02"].astype(str).str.strip().str.lower(),
        "yob02": pd.to_numeric(r02_num["m1_q04y"], errors="coerce"),
        "age02": pd.to_numeric(r02_num["m1_q05y"], errors="coerce"),
    })
    head_age = p02[p02["rel02"] == "head"].groupby(["psu", "hh"])["age02"].first()
    p02 = p02.merge(head_age.rename("head_age"), on=["psu", "hh"], how="left")
    p02["age_gap"] = p02["head_age"] - p02["age02"]

    nn02 = p02[p02["rel02"] == "niece_nephew"]
    gc02 = p02[p02["rel02"] == "grandchild"]
    assert len(nn02) == 217
    assert int((nn02["age_gap"] > 45).sum()) == 186
    assert len(gc02) == 919
    assert int((gc02["age_gap"] > 45).sum()) == 890

    # Longitudinal 2002 -> 2003 -> 2004 check on confirmed individuals.
    r03_cat = get_dataframe(
        alb / "2003/Data/w2_roster_all.dta",
        convert_categoricals=True,
        columns=["B1_Q04", "B1_Q17", "BFINLOC"],
    )
    r03_num = get_dataframe(
        alb / "2003/Data/w2_roster_all.dta",
        convert_categoricals=False,
        columns=["BHID", "BPNO", "PID", "B1_Q05Y"],
    )
    w2_hh = get_dataframe(
        alb / "2003/Data/w2_hh_all.dta",
        convert_categoricals=False,
        columns=["BHID", "B0_Q01", "B0_Q02"],
    )
    w2_hh["BHID"] = w2_hh["BHID"].astype(str).str.strip()

    p03 = pd.DataFrame({
        "BHID": r03_num["BHID"].astype(str).str.strip(),
        "PID": r03_num["PID"].astype(str).str.strip(),
        "BPNO": pd.to_numeric(r03_num["BPNO"], errors="coerce"),
        "rel03": r03_cat["B1_Q17"].map(normalize_albania_relationship),
        "sex03": r03_cat["B1_Q04"].astype(str).str.strip().str.lower(),
        "yob03": pd.to_numeric(r03_num["B1_Q05Y"], errors="coerce"),
        "fin03": r03_cat["BFINLOC"].astype(str),
    })
    p03_fin = (
        p03[p03["fin03"] == "final location"]
        .drop_duplicates(subset=["PID"])
        .merge(w2_hh, on="BHID", how="left")
    )
    m23 = p02.merge(
        p03_fin,
        left_on=["psu", "hh", "line"],
        right_on=["B0_Q01", "B0_Q02", "BPNO"],
        how="inner",
    )
    m23 = m23[(m23["sex02"] == m23["sex03"]) & ((m23["yob02"] - m23["yob03"]).abs() <= 1)]

    tracked_nn = m23[m23["rel02"] == "niece_nephew"]
    assert len(tracked_nn) == 72
    assert int((tracked_nn["rel03"] == "grandchild").sum()) == 55
    assert int((tracked_nn["rel03"] == "niece_nephew").sum()) == 16

    r04_cat = get_dataframe(
        alb / "2004/Data/w3_roster_all.dta",
        convert_categoricals=True,
        columns=["m1_q16", "cfinloc"],
    )
    r04_num = get_dataframe(
        alb / "2004/Data/w3_roster_all.dta",
        convert_categoricals=False,
        columns=["pid"],
    )
    p04 = pd.DataFrame({
        "pid": r04_num["pid"].astype(str).str.strip(),
        "rel04": r04_cat["m1_q16"].map(normalize_albania_relationship),
        "fin04": r04_cat["cfinloc"].astype(str),
    })
    p04_fin = p04[p04["fin04"] == "final location"].drop_duplicates(subset=["pid"])
    m234 = tracked_nn.merge(p04_fin, left_on="PID", right_on="pid", how="inner")
    assert int(((m234["rel03"] == "grandchild") & (m234["rel04"] == "grandchild")).sum()) == 50
