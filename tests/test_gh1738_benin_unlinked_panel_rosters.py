"""GH #1738: Audit of Benin 2021-22 households left unlinked by PanelHH whose
pre-loaded rosters point back to 2018-19.

Offline unit tests cover:
* 5-way ``PanelHH`` x key-recurrence partitioning (plus Group 5 preload split)
  and input validation guards;
* Group A (recurring ``Non panel``) continuation vs uncleared-preload vs
  cross-wired vs no-preload stratification;
* Group B / C same-grappe candidate matching, renumbered absent-origin
  continuations vs already-linked split-off collisions vs multi-claim target
  collisions, and wrong-grappe control calibration;
* single-pass ``id_walk`` safety & injective uniqueness checks;
* raw-age computation (ignoring any synthetic ``age`` column) and weight
  availability / within-grappe ``Non panel / Panel`` divergence;
* build-closure & cache-hash isolation (AST scan + ``_BUILD_TRANSFORMS``
  closure + deterministic 64-hex hash computation, with zero hardcoded hashes).

Held-data L1 tests (``@pytest.mark.requires_s3``) pin the exact 8,032-household
partition, aggregate link-quality metrics for Groups A / B / C against the 6,815
native links and controls, collision counts, and ``panel_weight`` availability.
"""
from __future__ import annotations

import ast
import re
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
import lsms_library._benin_unlinked_panel_rosters_audit as audit
from tests._held_checks import private_held_check

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Synthetic offline helpers (invented small IDs only; zero real HH IDs)
# ---------------------------------------------------------------------------

def _synthetic_covers_and_rosters():
    """Minimal synthetic 2018-19 & 2021-22 dataset exercising all 6 subgroups."""
    cover_18 = pd.DataFrame({
        "grappe": [1, 1, 1, 1, 2, 2],
        "menage": [1, 2, 3, 4, 1, 2],
        "s00q23a": ["2018-11-10"] * 6,
    })
    # 2021-22 covers:
    # (1,1): Panel, recurs, still -> linked
    # (1,2): Panel, recurs, all left -> panel_all_left
    # (1,9): Panel, new key -> panel_no_key (matches already-linked (1,1)!)
    # (1,3): Non panel, recurs -> nonpanel_recurring (high_conf_continuation)
    # (2,1): Non panel, recurs -> nonpanel_recurring (no_preload_roster)
    # (2,8): Non panel, new key, preload -> nonpanel_new_preload (renumbered from absent (2,2))
    # (2,9): Non panel, new key, no preload -> nonpanel_new_nopreload
    cover_21 = pd.DataFrame({
        "grappe": [1, 1, 1, 1, 2, 2, 2],
        "menage": [1, 2, 9, 3, 1, 8, 9],
        "PanelHH": ["Panel", "Panel", "Panel", "Non panel", "Non panel", "Non panel", "Non panel"],
        "s00q07d": ["Oui", "Oui", "Non", "Oui", "Oui", "Non", "Non"],
        "s00q07e": ["Oui", "Oui", "Oui", "Oui", "Non", "Oui", pd.NA],
        "s00q08": [
            "Rempli, ménage sélectionné",
            "Rempli, ménage sélectionné",
            "Rempli, ménage sélectionné",
            "Rempli, ménage sélectionné",
            "Rempli, ménage de remplacement",
            "Rempli, ménage sélectionné",
            "Rempli, ménage de remplacement",
        ],
        "s00q23a": ["2021-11-15"] * 7,
    })

    roster_18 = pd.DataFrame({
        "grappe": [1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2],
        "menage": [1, 1, 2, 3, 3, 4, 4, 1, 2, 2, 2],
        "s01q00a": [1, 2, 1, 1, 2, 1, 2, 1, 1, 2, 3],
        "s01q01": [1, 2, 1, 1, 2, 2, 1, 1, 1, 2, 1],
        "s01q02": [1, 2, 1, 1, 2, 1, 3, 1, 1, 2, 3],
        "s01q03c": [1980, 1985, 1975, 1970, 1974, 1965, 1990, 1960, 1982, 1986, 2008],
        "s01q04a": [np.nan] * 11,
    })

    roster_21 = pd.DataFrame({
        "grappe": [1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2],
        "menage": [1, 1, 2, 2, 9, 9, 3, 3, 1, 8, 8, 8, 9],
        "membres__id": [1, 2, 1, 2, 1, 2, 1, 2, 1, 1, 2, 3, 1],
        "s01q00aa": [1, 1, 2, np.nan, 1, 1, 1, 1, np.nan, 1, 1, 1, np.nan],
        "s01q01": [1, 2, np.nan, 2, 1, 2, 1, 2, 2, 1, 2, 1, 1],
        "s01q02": [1, 2, np.nan, 1, 1, 2, 1, 2, 1, 1, 2, 3, 1],
        "s01q03c": [1980, 1985, np.nan, 1992, 1980, 1985, 1970, 1975, 1995, 1982, 1986, 2008, 1990],
        "s01q04a": [np.nan] * 13,
    })
    return cover_18, cover_21, roster_18, roster_21


# ---------------------------------------------------------------------------
# Offline unit tests
# ---------------------------------------------------------------------------

class TestOfflinePartitionAndClassification:

    def test_five_way_partition_and_preload_split(self):
        c18, c21, _r18, r21 = _synthetic_covers_and_rosters()
        part = audit.partition_2021_households(c18, c21, r21)
        counts = audit.summarize_partition(part)
        assert counts == {
            "linked": 1,
            "panel_all_left": 1,
            "panel_no_key": 1,
            "nonpanel_recurring": 2,
            "nonpanel_new_total": 2,
            "nonpanel_new_preload": 1,
            "nonpanel_new_nopreload": 1,
            "total": 7,
        }
        assert part.loc[part["key"] == "1001", "group"].iloc[0] == "linked"
        assert part.loc[part["key"] == "1002", "group"].iloc[0] == "panel_all_left"
        assert part.loc[part["key"] == "1009", "group"].iloc[0] == "panel_no_key"
        assert set(part.loc[part["group"] == "nonpanel_recurring", "key"]) == {"1003", "2001"}
        assert part.loc[part["key"] == "2008", "group"].iloc[0] == "nonpanel_new_preload"
        assert part.loc[part["key"] == "2009", "group"].iloc[0] == "nonpanel_new_nopreload"

    def test_partition_validation_refuses_bad_vocab_or_codes(self):
        c18, c21, _r18, r21 = _synthetic_covers_and_rosters()
        bad_c21 = c21.copy()
        bad_c21.loc[0, "PanelHH"] = "Unknown"
        with pytest.raises(ValueError, match="PanelHH vocabulary"):
            audit.partition_2021_households(c18, bad_c21, r21)

        bad_r21 = r21.copy()
        bad_r21.loc[0, "s01q00aa"] = 9
        with pytest.raises(ValueError, match="s01q00aa codes"):
            audit.partition_2021_households(c18, c21, bad_r21)

        dup_c18 = pd.concat([c18, c18.iloc[[0]]], ignore_index=True)
        with pytest.raises(ValueError, match="not unique"):
            audit.partition_2021_households(dup_c18, c21, r21)

    def test_raw_age_uses_s01q04a_else_birth_year_never_individu_age(self):
        c18 = pd.DataFrame({"grappe": [1], "menage": [1], "s00q23a": ["2018-10-01"]})
        c21 = pd.DataFrame({"grappe": [1], "menage": [1], "s00q23a": ["2021-10-01"]})
        r18 = pd.DataFrame({
            "grappe": [1, 1], "menage": [1, 1], "s01q00a": [1, 2],
            "s01q01": [1, 2], "s01q02": [1, 2],
            "s01q03c": [1980, np.nan], "s01q04a": [np.nan, 30.0],
            "age": [99.0, 99.0],  # bogus back-filled column must be ignored
        })
        r21 = pd.DataFrame({
            "grappe": [1, 1], "menage": [1, 1], "membres__id": [1, 2],
            "s01q00aa": [1, 1], "s01q01": [1, 2], "s01q02": [1, 2],
            "s01q03c": [1980, np.nan], "s01q04a": [np.nan, 33.0],
            "age": [1.0, 1.0],
        })
        hh18, hh21 = audit.prepare_roster_members(c18, c21, r18, r21)
        assert hh18["1001"][1][3] == pytest.approx(38.0)
        assert hh18["1001"][2][3] == pytest.approx(30.0)
        assert hh21["1001"][0][5] == pytest.approx(41.0)
        assert hh21["1001"][1][5] == pytest.approx(33.0)
        sc = audit.score_household_pair(hh21["1001"], hh18["1001"])
        assert sc["still_sex_age_1_5"] == 2
        assert sc["still_sex_age_2_5"] == 2

    def test_classify_recurring_nonpanel_all_six_tiers(self):
        # Construct 6 households directly covering every Group A tier.
        rows = [
            # 1) high_conf_continuation
            {"n_pre": 2, "n_still": 2, "pre_subset": True, "still_retained_frac_18": 1.0,
             "still_sex_age_1_5": 2, "still_sex_rate": 1.0, "still_rel_rate": 1.0, "head_sex": 1.0},
            # 2) moderate_continuation (<50% retained, still_sex_age >= 1, sex_rate >= 0.75)
            {"n_pre": 3, "n_still": 3, "pre_subset": True, "still_retained_frac_18": 0.25,
             "still_sex_age_1_5": 1, "still_sex_rate": 1.0, "still_rel_rate": 0.67, "head_sex": 1.0},
            # 3) all_preloaded_left
            {"n_pre": 3, "n_still": 0, "pre_subset": True, "still_retained_frac_18": 0.0,
             "still_sex_age_1_5": 0, "still_sex_rate": 0.0, "still_rel_rate": 0.0, "head_sex": 0.0},
            # 4) preload_pid_exceeds_own_key
            {"n_pre": 5, "n_still": 4, "pre_subset": False, "still_retained_frac_18": 0.25,
             "still_sex_age_1_5": 1, "still_sex_rate": 0.75, "still_rel_rate": 0.75, "head_sex": 1.0},
            # 5) weak_or_uncleared_preload (age-heaped sex+rel match)
            {"n_pre": 2, "n_still": 2, "pre_subset": True, "still_retained_frac_18": 0.0,
             "still_sex_age_1_5": 0, "still_sex_rate": 1.0, "still_rel_rate": 1.0, "head_sex": 1.0},
            # 6) weak_or_uncleared_preload (discordant uncleared preload)
            {"n_pre": 2, "n_still": 2, "pre_subset": True, "still_retained_frac_18": 0.0,
             "still_sex_age_1_5": 0, "still_sex_rate": 0.5, "still_rel_rate": 0.5, "head_sex": 0.0},
            # 7) no_preload_roster
            {"n_pre": 0, "n_still": 0, "pre_subset": False, "still_retained_frac_18": 0.0,
             "still_sex_age_1_5": 0, "still_sex_rate": 0.0, "still_rel_rate": 0.0, "head_sex": 0.0},
        ]
        out = audit.classify_recurring_nonpanel(pd.DataFrame(rows))
        assert list(out["tier"]) == [
            "high_conf_continuation",
            "moderate_continuation",
            "all_preloaded_left",
            "preload_pid_exceeds_own_key",
            "weak_or_uncleared_preload",
            "weak_or_uncleared_preload",
            "no_preload_roster",
        ]
        assert list(out["age_heaped_sex_rel_match"]) == [False, False, False, False, True, False, False]

    def test_same_grappe_matching_distinguishes_renumbered_vs_splitoff_and_multiclaim(self):
        c18, c21, r18, r21 = _synthetic_covers_and_rosters()
        part = audit.partition_2021_households(c18, c21, r21)
        hh18, hh21 = audit.prepare_roster_members(c18, c21, r18, r21)

        linked_18 = set(part.loc[part["group"] == "linked", "key"])
        exc_18 = set(part.loc[part["group"] == "panel_all_left", "key"])
        rec_18 = set(part.loc[part["group"] == "nonpanel_recurring", "key"])

        # Group B: (2,8) should match absent (2,2) as high_conf_match with zero collisions
        b_df = part[part["group"] == "nonpanel_new_preload"]
        b_res = audit.match_same_grappe_candidates(
            b_df, c18, hh18, hh21,
            linked_18_keys=linked_18, excepted_18_keys=exc_18, recurring_nonpanel_18_keys=rec_18,
        )
        assert len(b_res) == 1
        assert b_res.iloc[0]["best_18_key"] == "2002"
        assert b_res.iloc[0]["origin_status"] == "absent_in_2021"
        assert b_res.iloc[0]["match_tier"] == "high_conf_match"
        assert not bool(b_res.iloc[0]["collides_with_linked_6815"])
        assert not bool(b_res.iloc[0]["multi_claim_high_conf"])

        # Group C: (1,9) matches already-linked (1,1) -> split-off / already_linked_6815 collision
        c_df = part[part["group"] == "panel_no_key"]
        c_res = audit.match_same_grappe_candidates(
            c_df, c18, hh18, hh21,
            linked_18_keys=linked_18, excepted_18_keys=exc_18, recurring_nonpanel_18_keys=rec_18,
        )
        assert len(c_res) == 1
        assert c_res.iloc[0]["best_18_key"] == "1001"
        assert c_res.iloc[0]["origin_status"] == "already_linked_6815"
        assert bool(c_res.iloc[0]["collides_with_linked_6815"])

        # Duplicate claim: two 2021-22 households claiming the same absent (2,2) target
        dup_target = pd.concat([
            b_df,
            b_df.assign(key="2010", id_2021="E2_2010", menage=10),
        ], ignore_index=True)
        hh21_dup = {**hh21, "2010": hh21["2008"]}
        dup_res = audit.match_same_grappe_candidates(
            dup_target, c18, hh18, hh21_dup,
            linked_18_keys=linked_18, excepted_18_keys=exc_18, recurring_nonpanel_18_keys=rec_18,
        )
        assert int(dup_res["multi_claim_high_conf"].sum()) == 2

    def test_single_pass_safety_checks_all_hazards(self):
        existing = {"E2_1001": "1001"}
        baseline = {"1001", "1003", "2002"}
        current = {"E2_1001", "E2_1003", "E2_2008", "E2_2010"}

        # Safe same-key link (Group A pattern)
        ok_same = audit.check_candidate_links_single_pass(
            existing, {"E2_1003": "1003"}, baseline, current
        )
        assert ok_same["single_pass_safe"] is True
        assert ok_same["same_key_only"] is True
        assert ok_same["n_cross_key_links"] == 0

        # Safe cross-key link (Group B strict renumbering): single-pass safe, but not same_key_only
        ok_cross = audit.check_candidate_links_single_pass(
            existing, {"E2_2008": "2002"}, baseline, current
        )
        assert ok_cross["single_pass_safe"] is True
        assert ok_cross["same_key_only"] is False
        assert ok_cross["n_cross_key_links"] == 1

        # Split-off collision with existing linked 1001
        col_existing = audit.check_candidate_links_single_pass(
            existing, {"E2_2008": "1001"}, baseline, current
        )
        assert col_existing["single_pass_safe"] is False
        assert col_existing["n_existing_target_collisions"] == 1

        # Multi-claim duplicate candidate target
        col_dup = audit.check_candidate_links_single_pass(
            existing, {"E2_2008": "2002", "E2_2010": "2002"}, baseline, current
        )
        assert col_dup["single_pass_safe"] is False
        assert col_dup["n_duplicate_candidate_targets"] == 1

        # Rename onto occupied raw 2021-22 id
        col_occ = audit.check_candidate_links_single_pass(
            existing, {"E2_2008": "2002"}, baseline, current | {"2002"}
        )
        assert col_occ["single_pass_safe"] is False
        assert col_occ["n_occupied"] == 1

        # Transitive chain
        col_chain = audit.check_candidate_links_single_pass(
            existing, {"E2_E2_1001": "E2_1001"}, baseline | {"E2_1001"}, current | {"E2_E2_1001"}
        )
        assert col_chain["single_pass_safe"] is False
        assert col_chain["n_chained"] == 1

    def test_weight_availability_and_panel_vs_nonpanel_divergence(self):
        c18, c21, _r18, r21 = _synthetic_covers_and_rosters()
        part = audit.partition_2021_households(c18, c21, r21)
        pond = pd.DataFrame({
            "grappe": c21["grappe"],
            "menage": c21["menage"],
            "poids": [100.0, 100.0, 100.0, 250.0, 400.0, 400.0, 400.0],
        })
        welf = pd.DataFrame({
            "grappe": c21["grappe"],
            "menage": c21["menage"],
            "hhweight": [100.0, 100.0, 100.0, 250.0, 400.0, 400.0, 400.0],
        })
        wsum = audit.summarize_weight_availability(part, pond, welf)
        assert wsum["raw_panel_weight_columns_in_ponderations"] == []
        assert wsum["raw_panel_weight_columns_in_welfare"] == []
        assert wsum["poids_equals_hhweight_all"] is True
        assert wsum["max_unique_poids_per_grappe_panelhh"] == 1
        wg = wsum["within_grappe_panel_vs_nonpanel"]
        assert wg["n_grappes_with_both"] == 1
        assert wg["n_different_weight"] == 1
        assert wg["median_nonpanel_to_panel_ratio"] == pytest.approx(2.5)


# ---------------------------------------------------------------------------
# Keep the diagnostic itself outside the production build closure.
# ---------------------------------------------------------------------------

class TestBuildClosureIsolation:

    def test_module_is_unimported_by_package_and_unreachable_from_build_transforms(self):
        """AST scan across lsms_library/ + _BUILD_TRANSFORMS closure check."""
        pkg_root = Path(ll.__file__).resolve().parent
        target_mod = "_benin_unlinked_panel_rosters_audit"
        importers: list[str] = []
        for py_path in sorted(pkg_root.rglob("*.py")):
            if py_path.name == f"{target_mod}.py":
                continue
            tree = ast.parse(py_path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if target_mod in alias.name:
                            importers.append(str(py_path.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target_mod in mod or any(target_mod in a.name for a in node.names):
                        importers.append(str(py_path.relative_to(pkg_root)))
        assert importers == [], f"Unexpected build/package imports: {importers}"

        R = sys.modules["lsms_library._build_registry"]
        seen, parts = set(), []
        for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
            parts += R._closure_parts(fn, seen)
        leaked = [p for p in parts if target_mod in p]
        assert leaked == [], leaked

    def test_benin_cache_hashes_are_deterministic_64_hex_without_hardcoding(self):
        """Verify Country._table_cache_hash and Wave._input_hash stay deterministic 64-hex."""
        c = ll.Country("Benin")
        h_sample_1 = c._table_cache_hash("sample", ["2018-19", "2021-22"])
        h_sample_2 = c._table_cache_hash("sample", ["2018-19", "2021-22"])
        h_roster_1 = c._table_cache_hash("household_roster", ["2018-19", "2021-22"])
        h_roster_2 = c._table_cache_hash("household_roster", ["2018-19", "2021-22"])
        assert h_sample_1 == h_sample_2 and _HEX64.match(h_sample_1 or "")
        assert h_roster_1 == h_roster_2 and _HEX64.match(h_roster_1 or "")

        w21 = c["2021-22"]
        wh_1 = w21._input_hash("sample")
        wh_2 = w21._input_hash("sample")
        assert wh_1 == wh_2 and _HEX64.match(wh_1 or "")


# ---------------------------------------------------------------------------
# Held-data L1 verification (requires Benin 2018-19 & 2021-22 L1 blobs)
# ---------------------------------------------------------------------------

@private_held_check
def audited_group_a(c18, c21, r18, r21):
    """Reproduce PR #2722 directly, independent of the crosswalk and its generator."""
    partition = audit.partition_2021_households(c18, c21, r21)
    assert audit.summarize_partition(partition) == audit.EXPECTED_PARTITION
    a = partition[partition["group"].eq("nonpanel_recurring")]
    pairs = pd.MultiIndex.from_frame(a[["grappe", "menage"]])

    def recurring(frame):
        return frame[pd.MultiIndex.from_frame(frame[["grappe", "menage"]]).isin(pairs)]

    then, now = audit.prepare_roster_members(*(recurring(x) for x in (c18, c21, r18, r21)))
    scores = pd.DataFrame([audit.score_household_pair(now[k], then[k]) for k in a["key"]])
    high = audit.classify_recurring_nonpanel(scores)["tier"].eq("high_conf_continuation")
    assert len(pairs) == 116 and int(high.sum()) == 45
    return frozenset(pairs[high.to_numpy(dtype=bool)])


@pytest.mark.requires_s3
class TestBeninHeldDataAudit:

    @pytest.fixture(scope="class")
    @private_held_check
    def report(self):
        return audit.audit_benin_unlinked_panel_rosters()

    @private_held_check
    def test_exact_five_way_partition_and_all_left_totals(self, report):
        assert report["partition"] == audit.EXPECTED_PARTITION
        flags = report["cover_flags_by_group"]
        total_all_left = sum(v["all_preloaded_left"] for v in flags.values())
        assert total_all_left == 81
        assert flags["panel_all_left"]["all_preloaded_left"] == 63
        assert flags["panel_no_key"]["all_preloaded_left"] == 1
        assert flags["nonpanel_recurring"]["all_preloaded_left"] == 1
        assert flags["nonpanel_new_preload"]["all_preloaded_left"] == 16

    @private_held_check
    def test_group_a_recurring_nonpanel_metrics_and_stratification(self, report):
        ga = report["group_a_recurring_nonpanel"]
        ov = ga["overall"]
        ctrl = ga["control"]
        assert ov["n_households"] == 116
        assert ov["n_with_preload"] == 96
        assert ov["n_preloaded_members"] == 465
        assert ov["n_preloaded_still"] == 422
        assert ov["n_preloaded_left"] == 43
        assert ov["pre_pid_match_rate"] == pytest.approx(460 / 465, abs=0.001)
        assert ov["still_sex_rate"] > 0.95 and ctrl["still_sex_rate"] < 0.65
        assert ov["still_sex_age_1_5_rate"] > 0.55 and ctrl["still_sex_age_1_5_rate"] < 0.15

        # Exact 6-tier stratification of the 116 households
        tiers = ga["tiers"]
        assert tiers["high_conf_continuation"]["n_households"] == 45
        assert tiers["moderate_continuation"]["n_households"] == 21
        assert tiers["weak_or_uncleared_preload"]["n_households"] == 26
        assert tiers["preload_pid_exceeds_own_key"]["n_households"] == 3
        assert tiers["all_preloaded_left"]["n_households"] == 1
        assert tiers["no_preload_roster"]["n_households"] == 20
        assert sum(t["n_households"] for t in tiers.values()) == 116

        # High-confidence continuations exceed linked benchmark; no-preload sits at control
        assert tiers["high_conf_continuation"]["still_sex_rate"] > 0.98
        assert tiers["high_conf_continuation"]["still_sex_age_1_5_rate"] > 0.80
        assert tiers["no_preload_roster"]["head_sex_rate"] < 0.55
        assert tiers["no_preload_roster"]["s00q08_replacement"] == 10

        # Cross-wired pre-loaded rosters matching another same-grappe 2018-19 HH
        assert ga["n_cross_wired_matching_other_same_grappe"] == 4
        assert ga["single_pass_check_high_and_moderate"]["single_pass_safe"] is True
        assert ga["single_pass_check_high_and_moderate"]["same_key_only"] is True
        assert ga["single_pass_check_high_and_moderate"]["n_candidates"] == 66

    @private_held_check
    def test_group_b_new_key_preload_renumbered_vs_collisions(self, report):
        gb = report["group_b_new_key_preload"]
        assert gb["overall_best_same_grappe"]["n_households"] == 96
        assert gb["overall_best_same_grappe"]["n_preloaded_members"] == 422
        assert gb["overall_best_same_grappe"]["n_preloaded_still"] == 334
        assert gb["overall_best_same_grappe"]["n_preloaded_left"] == 88

        ct = gb["crosstab_tier_x_origin"]
        # Strict 1-to-1 renumbered continuations: 29/29 absent in 2021, 0 linked collisions
        assert ct["high_conf_match"]["absent_in_2021"] == 29
        assert ct["high_conf_match"].get("already_linked_6815", 0) == 0
        assert gb["wrong_grappe_control_tier_counts"].get("high_conf_match", 0) == 1
        assert gb["tier_scores"]["high_conf_match"]["still_sex_rate"] > 0.99
        assert gb["tier_scores"]["high_conf_match"]["still_sex_age_1_5_rate"] > 0.80
        assert gb["n_multi_claim_high_conf_rows"] == 0
        assert gb["single_pass_check_high_conf"]["single_pass_safe"] is True
        assert gb["single_pass_check_high_conf"]["same_key_only"] is False

        # Relaxing to probable (+11) introduces 1 duplicate target -> single_pass_safe=False
        assert sum(ct["probable_match"].values()) == 11
        assert ct["probable_match"]["absent_in_2021"] == 10
        assert ct["probable_match"]["recurs_nonpanel_116"] == 1
        assert gb["n_multi_claim_high_or_probable_rows"] == 2
        assert gb["single_pass_check_high_and_probable"]["single_pass_safe"] is False
        assert gb["single_pass_check_high_and_probable"]["n_duplicate_candidate_targets"] == 1

        # 16 all-preloaded-left households
        assert sum(ct["all_preloaded_left"].values()) == 16

    @private_held_check
    def test_group_c_panel_no_key_has_zero_absent_matches_and_one_linked_collision(self, report):
        gc = report["group_c_panel_no_key"]
        assert gc["n_households"] == 11
        assert gc["n_s00q07d_non"] == 11
        assert gc["n_s00q07e_oui"] == 10
        assert gc["n_preloaded_members"] == 18
        assert gc["n_preloaded_still"] == 15
        assert gc["n_preloaded_left"] == 3
        assert gc["n_all_preloaded_left"] == 1
        assert gc["n_in_grappes_with_zero_absent_2018"] == 8
        assert gc["n_with_any_absent_2018_sex_age_match"] == 0
        assert gc["n_best_match_already_linked_6815"] == 11
        assert gc["n_multi_member_sex_age_collision_with_6815"] == 1

    @private_held_check
    def test_weight_availability_and_served_sample_panel_weight(self, report):
        w = report["weights"]
        assert w["raw_panel_weight_columns_in_ponderations"] == []
        assert w["raw_panel_weight_columns_in_welfare"] == []
        assert w["poids_equals_hhweight_all"] is True
        assert w["max_unique_poids_per_grappe_panelhh"] == 1
        wg = w["within_grappe_panel_vs_nonpanel"]
        assert wg["n_grappes_with_both"] == 337
        assert wg["n_equal_weight"] == 0
        assert wg["n_different_weight"] == 337
        assert wg["median_nonpanel_to_panel_ratio"] > 2.0

        # All 6,860 links, native and inferred, have the proxy (ruling 2026-12-31).
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            samp = ll.Country("Benin").sample(waves=["2021-22"]).reset_index()
        assert len(samp) == 8032
        assert int(samp["panel_weight"].notna().sum()) == 6860
        assert int(samp["panel_weight"].isna().sum()) == 1172
        assert int(samp["weight"].notna().sum()) == 8032
        inferred = samp["Derivation"].eq(
            "Benin::panel_ids::same-key-roster-continuation+Benin::sample::region-milieu-stratum")
        assert int(inferred.sum()) == 45
        assert samp.loc[inferred, "panel_weight"].notna().all()
