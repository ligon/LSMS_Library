"""Tests for GhanaLSS GLSS1--3 sample & labor audits (GH #1142, #1139, #1138).

Offline tests exercise synthetic frames using purely synthetic cluster and
household IDs (9xxx / 8xxx) with zero microdata or PII. Held-data tests are
marked ``@pytest.mark.requires_s3`` and verify the empirical measurements
directly against the wave L1 files.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import _ghanalss_glss123_sample_audit as audit
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# Offline tests -- YAML duplicate-key check (#1142)
# ---------------------------------------------------------------------------

def test_find_duplicate_yaml_top_keys_detects_duplicate_and_clean():
    dup_yaml = "a:\n  x: 1\nb:\n  y: 2\na:\n  x: 3\n"
    clean_yaml = "a:\n  x: 1\nb:\n  y: 2\n"
    assert audit.find_duplicate_yaml_top_keys(dup_yaml) == ["a"]
    assert audit.find_duplicate_yaml_top_keys(clean_yaml) == []


def test_ghanalss_1991_92_data_info_has_no_duplicate_top_keys():
    yml_path = countries_root() / "GhanaLSS" / "1991-92" / "_" / "data_info.yml"
    assert audit.find_duplicate_yaml_top_keys(yml_path) == []
    parsed = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
    assert parsed["sample"] == {
        "file": "POV_GH.DTA",
        "idxvars": {"i": ["clust", "nh"]},
        "myvars": {
            "v": "clust",
            "weight": "weight",
            "panel_weight": "weight",
            "strata": "region",
            "Rural": "loc2",
        },
    }
    assert parsed["cluster_features"] == {
        "file": "POV_GH.DTA",
        "idxvars": {"v": "clust"},
        "myvars": {"Region": "region", "Rural": "loc2"},
    }


# ---------------------------------------------------------------------------
# Offline synthetic tests -- #1142 (GLSS3 coverage & cluster constancy)
# ---------------------------------------------------------------------------

def test_audit_glss3_sample_coverage_synthetic_splits_in_vs_outside_clusters():
    pov = pd.DataFrame({
        "clust": [9001, 9001, 9002, 9002],
        "nh": [1, 2, 1, 2],
        "region": [1, 1, 5, 5],
        "loc2": [1, 1, 2, 2],
        "loc3": [1, 1, 3, 3],
        "loc5": [1, 1, 4, 4],
        "ez": [1, 1, 3, 3],
        "weight": [1.0, 1.0, 1.0, 1.0],
    })
    # Two missing HHs: (9001, 3) in POV cluster 9001, and (9003, 1), (9003, 2) in non-POV cluster 9003
    s0a = pd.DataFrame({
        "clust": [9001, 9001, 9001, 9002, 9002, 9003, 9003],
        "nh": [1, 2, 3, 1, 2, 1, 2],
    })
    s1 = pd.DataFrame({
        "clust": [9001, 9001, 9001, 9001, 9002, 9002, 9003, 9003, 9003],
        "nh": [1, 2, 3, 3, 1, 2, 1, 1, 2],
        "pid": [1, 1, 1, 2, 1, 1, 1, 2, 1],
    })
    cs1 = pd.DataFrame({
        "clust": [9002, 9003],
        "region": [5, 5],
        "ecozone": [3, 3],
    })

    res = audit.audit_glss3_sample_coverage(pov, s0a, s1, cs1_df=cs1)
    assert res["pov_households"] == 4
    assert res["s0a_households"] == 7
    assert res["s0a_equals_s1_households"] is True
    assert res["missing_households_total"] == 3
    assert res["missing_in_pov_clusters_hh"] == 1
    assert res["missing_outside_pov_clusters_hh"] == 2
    assert res["missing_in_pov_clusters"] == [9001]
    assert res["missing_outside_pov_clusters"] == [9003]
    assert res["missing_roster_rows_total"] == 5
    assert res["missing_roster_rows_in_pov_clusters"] == 2
    assert res["missing_roster_rows_outside_pov_clusters"] == 3
    assert res["pov_singleton_clusters"] == 0
    for col in ("region", "loc2", "ez", "weight"):
        assert res["constancy"][col]["mixed_clusters"] == 0
    assert res["cs1"]["matched_rows"] == 1
    assert res["cs1"]["unmatched_rows"] == 1
    assert res["cs1"]["region_exact_agreement"] == 1
    assert res["cs1"]["matched_loc2_counts"] == {2: 1}
    assert res["cs1"]["outside_pov_cluster_records"] == [{"clust": 9003, "region": 5, "ecozone": 3}]


def test_audit_glss3_sample_coverage_detects_mixed_cluster():
    pov = pd.DataFrame({
        "clust": [9001, 9001],
        "nh": [1, 2],
        "region": [1, 2],
        "loc2": [1, 1],
        "weight": [1.0, 1.0],
    })
    s0a = pov[["clust", "nh"]].copy()
    s1 = pov[["clust", "nh"]].assign(pid=1)
    res = audit.audit_glss3_sample_coverage(pov, s0a, s1)
    assert res["constancy"]["region"]["mixed_clusters"] == 1
    assert res["constancy"]["loc2"]["mixed_clusters"] == 0


# ---------------------------------------------------------------------------
# Offline synthetic tests -- #1139 (GLSS1/2 cover-only classification)
# ---------------------------------------------------------------------------

def test_classify_glss12_cover_only_households_synthetic():
    y00a = pd.DataFrame([
        # Regular interviewed HH + replacement target 900117
        dict(CLUST=9001, NH=1, HID=900101, LOC=1, HHSAME=1, RELIGION=1, LANGHD=2,
             REPLACES=np.nan, REPLACED=np.nan, DAY1=10, MO1=2, YR1=88, DAY2=24, MO2=2, YR2=88,
             INTID=34, SUPERID=5, OPERID=67),
        dict(CLUST=9001, NH=17, HID=900117, LOC=1, HHSAME=1, RELIGION=2, LANGHD=2,
             REPLACES=2, REPLACED=np.nan, DAY1=10, MO1=2, YR1=88, DAY2=24, MO2=2, YR2=88,
             INTID=34, SUPERID=5, OPERID=67),
        # Class 1: replaced non-respondent stub (900102 -> 900117)
        dict(CLUST=9001, NH=2, HID=900102, LOC=1, HHSAME=2, RELIGION=np.nan, LANGHD=np.nan,
             REPLACES=np.nan, REPLACED=17, DAY1=10, MO1=2, YR1=88, DAY2=np.nan, MO2=np.nan, YR2=np.nan,
             INTID=34, SUPERID=5, OPERID=67),
        # Class 1b: unlocated non-respondent stub (900103, LOC=2)
        dict(CLUST=9001, NH=3, HID=900103, LOC=2, HHSAME=2, RELIGION=np.nan, LANGHD=np.nan,
             REPLACES=np.nan, REPLACED=np.nan, DAY1=10, MO1=2, YR1=88, DAY2=np.nan, MO2=np.nan, YR2=np.nan,
             INTID=34, SUPERID=5, OPERID=67),
        # Class 2: complete two-round cover mis-keyed by 1 on NH (900118 for roster 900119)
        dict(CLUST=9001, NH=18, HID=900118, LOC=1, HHSAME=1, RELIGION=1, LANGHD=2,
             REPLACES=7, REPLACED=np.nan, DAY1=11, MO1=2, YR1=88, DAY2=24, MO2=2, YR2=88,
             INTID=34, SUPERID=5, OPERID=67),
    ])
    y01a = pd.DataFrame([
        dict(CLUST=9001, NH=1, HID=900101, PID=1),
        dict(CLUST=9001, NH=17, HID=900117, PID=1),
        dict(CLUST=9001, NH=19, HID=900119, PID=1),
        dict(CLUST=9001, NH=19, HID=900119, PID=2),
    ])
    y12a = pd.DataFrame({"HID": [900101, 900117, 900119]})
    y12b = pd.DataFrame({"HID": []})

    out = audit.classify_glss12_cover_only_households(
        y00a, y01a, y12a, y12b, other_module_counts={"900102": [("Y09A.DAT", 1)]}
    ).set_index("hid")
    assert set(out.index) == {"900102", "900103", "900118"}
    assert out.loc["900102", "category"] == "replaced_nonrespondent_stub"
    assert bool(out.loc["900102", "target_in_y00a"]) is True
    assert bool(out.loc["900102", "target_in_y01a"]) is True
    assert int(out.loc["900102", "target_replaces"]) == 2
    assert out.loc["900102", "other_modules"] == "Y09A.DAT:1"
    assert out.loc["900103", "category"] == "unlocated_nonrespondent_stub"
    assert out.loc["900118", "category"] == "completed_cover_miskey_candidate"

    y16a = pd.DataFrame([dict(HID=900119, INTDA=10, INTMA=2, INTYA=88)])
    y16b = pd.DataFrame([dict(HID=900119, INTDB=23, INTMB=2, INTYB=88)])
    pair = audit.compare_cover_to_module_pair(
        y00a, y01a, cover_hid="900118", module_hid="900119", y16a_df=y16a, y16b_df=y16b
    )
    assert pair["same_cluster"] is True
    assert pair["nh_diff"] == 1
    assert pair["cover_has_complete_two_round"] is True
    assert pair["cover_r1_date"] == (11, 2, 88)
    assert pair["module_r1_date"] == (10, 2, 88)
    assert pair["cover_r2_date"] == (24, 2, 88)
    assert pair["module_r2_date"] == (23, 2, 88)
    assert pair["module_roster_persons"] == 2
    assert pair["cover_cluster_y00a_only_nhs"] == [2, 3, 18]
    assert pair["cover_cluster_y01a_only_nhs"] == [19]


# ---------------------------------------------------------------------------
# Offline synthetic tests -- #1138 (GLSS1/2 labor orphan scoring)
# ---------------------------------------------------------------------------

def test_score_labor_cluster_candidates_distinguishes_transposition_from_excluded():
    # Genuine clusters 8101 (complete Y05B1) and 8102 (missing Y05B1, with OCCMSWK==1 in Y05E1)
    y01a = pd.DataFrame([
        dict(CLUST=8101, NH=1, HID=810101, PID=1),
        dict(CLUST=8101, NH=2, HID=810102, PID=1),
        dict(CLUST=8102, NH=1, HID=810201, PID=1),
        dict(CLUST=8102, NH=2, HID=810202, PID=1),
    ])
    orphan_b1 = pd.DataFrame([
        dict(CLUST=8192, NH=1, HID=819201, PID=1, OCCM=41.0),
        dict(CLUST=8192, NH=2, HID=819202, PID=1, OCCM=84.0),
    ])
    y05b1 = pd.concat([
        pd.DataFrame([
            dict(CLUST=8101, NH=1, HID=810101, PID=1, OCCM=61.0),
            dict(CLUST=8101, NH=2, HID=810102, PID=1, OCCM=61.0),
        ]),
        orphan_b1,
    ], ignore_index=True)
    y05e1 = pd.DataFrame([
        dict(CLUST=8101, NH=1, HID=810101, PID=1, OCCMY=61.0, OCCMSWK=1),
        dict(CLUST=8101, NH=2, HID=810102, PID=1, OCCMY=61.0, OCCMSWK=1),
        dict(CLUST=8102, NH=1, HID=810201, PID=1, OCCMY=41.0, OCCMSWK=1),
        dict(CLUST=8102, NH=2, HID=810202, PID=1, OCCMY=84.0, OCCMSWK=1),
    ])

    res = audit.score_labor_cluster_candidates(
        orphan_b1, y01a, y05b1, y05e1, orphan_cluster="8192"
    )
    assert res["y05b1_missing_genuine_clusters"] == ["8102"]
    assert res["max_e1_same_missing_from_b1"] == 2
    top = res["candidates"].iloc[0]
    assert top["clust"] == "8102"
    assert int(top["hamming_dist"]) == 1
    assert int(top["occ_matches"]) == 2

    orphans = audit.audit_glss12_labor_orphans(
        ["810101", "810102", "810201", "810202"],
        {"main": y05b1, "main_12m": y05e1},
    )
    assert sorted(orphans["hid"].tolist()) == ["819201", "819202"]


# ---------------------------------------------------------------------------
# Held-data L1 tests (@pytest.mark.requires_s3) -- verified on node-local L1
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_held_glss3_1991_92_sample_coverage_and_constancy_gh1142():
    res = audit.load_glss3_sample_audit(include_module_scan=True)
    assert res["pov_households"] == 4523
    assert res["pov_clusters"] == 365
    assert res["s0a_households"] == 4552
    assert res["s0a_clusters"] == 366
    assert res["s1_rows"] == 20403
    assert res["s0a_equals_s1_households"] is True
    assert res["pov_minus_s0a"] == 0
    assert res["missing_households_total"] == 29
    assert res["missing_in_pov_clusters_hh"] == 19
    assert res["missing_outside_pov_clusters_hh"] == 10
    assert res["missing_outside_pov_clusters"] == [3743]
    assert res["missing_roster_rows_total"] == 142
    assert res["missing_roster_rows_in_pov_clusters"] == 97
    assert res["missing_roster_rows_outside_pov_clusters"] == 45
    assert res["pov_singleton_clusters"] == 0
    for col in ("region", "loc2", "loc3", "loc5", "ez", "weight"):
        assert res["constancy"][col]["mixed_clusters"] == 0
        assert res["constancy"][col]["nulls"] == 0

    cs1 = res["cs1"]
    assert cs1["matched_rows"] == 280
    assert cs1["unmatched_rows"] == 1
    assert cs1["matched_loc2_counts"] == {2.0: 280}
    assert cs1["region_exact_agreement"] == 261
    assert cs1["ecozone_exact_agreement"] == 278
    assert len(cs1["outside_pov_cluster_records"]) == 1
    rec3743 = cs1["outside_pov_cluster_records"][0]
    assert int(rec3743["clust"]) == 3743
    assert int(rec3743["region"]) == 5
    assert int(rec3743["ecozone"]) == 3

    mod = res["module_scan"].set_index("file")
    assert int(mod.loc["S0A.DTA", "missing_hh"]) == 29
    assert int(mod.loc["S1.DTA", "missing_hh"]) == 29
    assert int(mod.loc["S2.DTA", "missing_hh"]) == 29
    assert int(mod.loc["S7.DTA", "missing_hh"]) == 29
    assert int(mod.loc["S8H.DTA", "missing_hh"]) == 0
    assert int(mod.loc["S9B.DTA", "missing_hh"]) == 0
    assert int(mod.loc["S10A.DTA", "missing_hh"]) == 0


@pytest.mark.requires_s3
def test_held_glss12_cover_only_audit_gh1139():
    r87 = audit.load_glss12_cover_only_audit("1987-88")
    t87 = r87["table"].set_index("hid")
    assert r87["cover_only_count"] == 12
    assert r87["scanned_hid_files"] == 75
    assert (t87["category"] == "completed_cover_miskey_candidate").sum() == 1
    assert t87.loc["114518", "category"] == "completed_cover_miskey_candidate"
    assert (t87["category"] == "replaced_nonrespondent_stub").sum() == 10
    assert (t87["category"] == "unlocated_nonrespondent_stub").sum() == 1
    assert t87.loc["119006", "category"] == "unlocated_nonrespondent_stub"
    # Every replaced stub's target exists in both Y00A and Y01A
    rep87 = t87[t87["category"] == "replaced_nonrespondent_stub"]
    assert rep87["target_in_y00a"].all() and rep87["target_in_y01a"].all()
    # 11 of 12 appear in 0 other modules; only 111202 has a 1-row blank stub in Y09A.DAT
    assert int((t87["other_module_count"] == 0).sum()) == 11
    assert t87.loc["111202", "other_modules"] == "Y09A.DAT:1"

    p45 = r87["pair_114518_114519"]
    assert p45["same_cluster"] is True
    assert p45["nh_diff"] == 1
    assert p45["cover_has_complete_two_round"] is True
    assert p45["cover_cluster_y00a_count"] == 31
    assert p45["cover_cluster_y01a_count"] == 31
    assert p45["cover_cluster_y00a_only_nhs"] == [18]
    assert p45["cover_cluster_y01a_only_nhs"] == [19]

    r88 = audit.load_glss12_cover_only_audit("1988-89")
    t88 = r88["table"].set_index("hid")
    assert r88["cover_only_count"] == 1
    assert r88["scanned_hid_files"] == 81
    assert t88.loc["260605", "category"] == "replaced_nonrespondent_stub"
    assert t88.loc["260605", "replacement_target_hid"] == "260619"
    assert bool(t88.loc["260605", "target_in_y00a"]) is True
    assert bool(t88.loc["260605", "target_in_y01a"]) is True
    assert int(t88.loc["260605", "target_replaces"]) == 5
    assert t88.loc["260605", "other_modules"] == "EXPEND.DAT:1"

    p88 = r88["pair_260605_220629"]
    assert p88["same_cluster"] is False
    assert p88["cover_has_complete_two_round"] is False
    assert set(p88["cover_cluster_staff"]["intid"]).isdisjoint(p88["module_cluster_staff"]["intid"])
    assert set(p88["cover_cluster_staff"]["superid"]).isdisjoint(p88["module_cluster_staff"]["superid"])


@pytest.mark.requires_s3
def test_held_glss12_labor_orphan_audit_gh1138():
    res = audit.load_glss12_labor_orphan_audit()
    g2 = res["glss2_2198"]
    assert g2["orphan_rows"] == 19
    assert g2["orphan_households"] == 15
    assert g2["genuine_clusters_count"] == 170
    assert g2["y05b1_missing_genuine_clusters"] == []
    assert g2["max_e1_same_missing_from_b1"] == 2
    assert g2["price_dat_rows"] == 48
    assert g2["zscoreh_rows"] == 7
    assert g2["zscoreh_y16_matches"] == 0
    assert g2["zscoreh_non_sample_prefixes"] == ["2177", "2198", "2209"]
    assert g2["ag_industry_111_rows"] == 0

    g1 = res["glss1_112516"]
    assert g1["clust_in_sample"] is True
    assert g1["clust_y00a_hh_count"] == 15
    assert g1["clust_y01a_hh_count"] == 15
    assert 16 not in g1["clust_y00a_nhs"]
    assert g1["y05e1_rows"] == 1
    assert g1["y16a_rows"] == 2
    assert g1["y16b_rows"] == 2
    assert g1["zscore_rows"] == 1
    assert g1["y16a_pid1_global_matches"] == 1
