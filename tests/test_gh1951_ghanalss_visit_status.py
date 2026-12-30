"""Regression & diagnostic test suite for GH #1951 (GhanaLSS 7-wave visit-status
inventory, independent cover x food cross-tabulation, and pre-ruling refusal/degrade
rules; split from GH #1148).

Includes:
  * Fast offline synthetic unit tests (``-m "not requires_s3"``) covering:
      - 7-wave cover-evidence taxonomy;
      - ``#1148``-style independent cross-tabulation of cover status/date vs.
        purchase rows and own-production rows (both failure directions:
        accepted/dated visit with zero food, and positive food on missing,
        blank, partial, discontinued/NA, undated, duplicated, or out-of-vocab
        cover slots);
      - GLSS3-style urban (11-visit) vs. rural (8-visit, slots 9..11 blank)
        stratification without misclassifying rural slots 9..11;
      - GLSS7-style household-level binary summary (``hhstatus``) cross-tab;
      - Pre-ruling refusal/degrade rules separating ``purchased`` and
        ``produced`` without selecting any household-specific denominator.
  * Zero cache-hash coupling proof:
      - AST scan confirming no production module in ``lsms_library`` imports
        ``_ghanalss_visit_status_audit``;
      - ``_BUILD_TRANSFORMS`` closure check proving zero registration and zero
        transitive closure coupling;
      - Deterministic 64-hex ``Country._table_cache_hash`` and
        ``Wave._input_hash`` verification (without hardcoding hash literals).
  * ``@pytest.mark.requires_s3`` held-data 7-wave inventory assertions pinning
    exact aggregate counts (zero real household identifiers).
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, _build_registry
from lsms_library import _ghanalss_visit_status_audit as audit


# ---------------------------------------------------------------------------
# Fast offline synthetic unit tests (no S3 / no L1 blobs required)
# ---------------------------------------------------------------------------


def test_wave_cover_schema_inventory_covers_all_seven_waves():
    inv = audit.wave_cover_schema_inventory()
    assert list(inv["wave"]) == list(audit.GHANALSS_WAVES)
    by_w = inv.set_index("wave")

    assert by_w.loc["1987-88", "evidence_tier"] == "round_dates_only_no_visit_result"
    assert bool(by_w.loc["1987-88", "has_per_visit_result"]) is False
    assert bool(by_w.loc["1987-88", "own_prod_separate_recall"]) is True

    assert by_w.loc["1988-89", "evidence_tier"] == "section_result_only"
    assert bool(by_w.loc["1988-89", "has_section_result"]) is True
    assert bool(by_w.loc["1988-89", "own_prod_separate_recall"]) is True

    assert bool(by_w.loc["1991-92", "stratified_schedule"]) is True
    assert pd.isna(by_w.loc["1991-92", "scheduled_consumption_asks"])

    for w in ("1998-99", "2005-06", "2012-13"):
        assert bool(by_w.loc[w, "has_per_visit_result"]) is True
        assert bool(by_w.loc[w, "has_per_visit_date"]) is True
        assert bool(by_w.loc[w, "stratified_schedule"]) is False

    assert by_w.loc["1998-99", "recall_basis_expected"] == "config-comment"
    assert by_w.loc["2012-13", "recall_basis_expected"] == "config-comment"

    assert by_w.loc["2016-17", "evidence_tier"] == "hh_binary_summary_only"
    assert bool(by_w.loc["2016-17", "has_per_visit_result"]) is False
    assert bool(by_w.loc["2016-17", "has_per_visit_date"]) is False
    assert bool(by_w.loc["2016-17", "has_hh_final_status"]) is True


def test_synthetic_visit_crosstab_both_gh1148_directions_and_immutability():
    """Verify both #1148 failure directions separately for purchases & own-prod."""
    # Synthetic households over visits 2..3 (10 households x 2 visits = 20 slots)
    cover_rows = pd.DataFrame(
        [
            # HH_OK: both visits complete & dated, has purchases & own-prod at v2, ZERO food at v3 (Dir 1)
            {"i": "SYN_OK", "visit": 2, "result": 1, "dated": True},
            {"i": "SYN_OK", "visit": 3, "result": 1, "dated": True},
            # HH_PART: v2 partial & dated with positive purchases ONLY; v3 discontinued with positive own-prod ONLY
            {"i": "SYN_PART", "visit": 2, "result": 2, "dated": True},
            {"i": "SYN_PART", "visit": 3, "result": 3, "dated": True},
            # HH_BLANK: v2 blank result + dated with positive purchases; v3 complete but undated with positive both
            {"i": "SYN_BLANK", "visit": 2, "result": np.nan, "dated": True},
            {"i": "SYN_BLANK", "visit": 3, "result": 1, "dated": False},
            # HH_MISS_SLOT: v2 complete & dated (zero purchases, pos own-prod); v3 missing slot with pos purchases
            {"i": "SYN_MISS_SLOT", "visit": 2, "result": 1, "dated": True},
            # HH_DUP: v2 duplicate conflicting rows (1 and 2) with pos pur; v3 out-of-vocab code 4 with pos own
            {"i": "SYN_DUP", "visit": 2, "result": 1, "dated": True},
            {"i": "SYN_DUP", "visit": 2, "result": 2, "dated": True},
            {"i": "SYN_DUP", "visit": 3, "result": 4, "dated": True},
            # SYN_NO_COVER: absent from cover_rows entirely, yet has positive food at v2
        ]
    )
    pur = pd.DataFrame(
        [
            {"i": "SYN_OK", "visit": 2},
            {"i": "SYN_PART", "visit": 2},
            {"i": "SYN_BLANK", "visit": 2},
            {"i": "SYN_BLANK", "visit": 3},
            {"i": "SYN_MISS_SLOT", "visit": 3},
            {"i": "SYN_DUP", "visit": 2},
            {"i": "SYN_NO_COVER", "visit": 2},
        ]
    )
    own = pd.DataFrame(
        [
            {"i": "SYN_OK", "visit": 2},
            {"i": "SYN_PART", "visit": 3},
            {"i": "SYN_BLANK", "visit": 3},
            {"i": "SYN_MISS_SLOT", "visit": 2},
            {"i": "SYN_DUP", "visit": 3},
            {"i": "SYN_NO_COVER", "visit": 2},
        ]
    )
    cover_before = cover_rows.copy(deep=True)
    pur_before = pur.copy(deep=True)
    own_before = own.copy(deep=True)

    households = [
        "SYN_OK",
        "SYN_PART",
        "SYN_BLANK",
        "SYN_MISS_SLOT",
        "SYN_DUP",
        "SYN_NO_COVER",
    ]
    grid = audit.normalize_per_visit_cover(
        cover_rows, households=households, visit_range=[2, 3]
    )
    res = audit.cross_tabulate_visit_status_vs_food(grid, pur, own)

    # Inputs must never be mutated.
    pd.testing.assert_frame_equal(cover_rows, cover_before)
    pd.testing.assert_frame_equal(pur, pur_before)
    pd.testing.assert_frame_equal(own, own_before)

    ct = res["crosstab"]
    assert int(ct["n_slots"].sum()) == 12
    assert int(ct.loc["complete_dated", "n_slots"]) == 3
    assert int(ct.loc["no_cover_hh", "n_slots"]) == 2
    assert int(ct.loc["missing_slot", "n_slots"]) == 1
    assert int(ct.loc["dup_conflict", "n_slots"]) == 1
    assert int(ct.loc["out_of_vocab", "n_slots"]) == 1

    # Direction 1: accepted & dated slots with zero food rows
    d1 = res["direction_1_accepted_zero_food"]
    assert d1["accepted_dated_slots"] == 3
    assert d1["pur_zero_on_accepted_dated"] == 2  # SYN_OK v3 + SYN_MISS_SLOT v2
    assert d1["own_zero_on_accepted_dated"] == 1  # SYN_OK v3
    assert d1["either_zero_on_accepted_dated"] == 1  # SYN_OK v3

    # Direction 2: positive food sitting beside non-accepted cover status
    d2 = res["direction_2_food_without_accepted"]
    assert d2["pur_pos_without_accepted_dated"] == 6
    assert d2["own_pos_without_accepted_dated"] == 4
    assert d2["pur_pos_on_missing_cover_or_slot"] == 2  # SYN_MISS_SLOT v3 + SYN_NO_COVER v2
    assert d2["own_pos_on_missing_cover_or_slot"] == 1  # SYN_NO_COVER v2
    assert d2["pur_pos_on_blank_status"] == 1
    assert d2["pur_pos_on_partial"] == 1
    assert d2["own_pos_on_discontinued_or_na"] == 1
    assert d2["pur_pos_on_undated_complete"] == 1
    assert d2["own_pos_on_undated_complete"] == 1
    assert d2["pur_pos_on_dup_slot"] == 1
    assert d2["own_pos_on_out_of_vocab"] == 1


def test_synthetic_stratified_glss3_respects_urban_rural_slot_boundary():
    """Rural visits 9..11 are structurally blank and separated from visits 2..8."""
    rows = []
    # Urban HH: visits 2..11 complete_dated
    for v in range(2, 12):
        rows.append({"i": "SYN_URB", "visit": v, "result": 1, "dated": True})
    # Rural HH: visits 2..8 complete_dated; visits 9..11 blank & undated (structural)
    for v in range(2, 9):
        rows.append({"i": "SYN_RUR", "visit": v, "result": 1, "dated": True})
    for v in range(9, 12):
        rows.append({"i": "SYN_RUR", "visit": v, "result": np.nan, "dated": False})

    cover = pd.DataFrame(rows)
    pur = pd.DataFrame(
        [{"i": "SYN_URB", "visit": v} for v in range(2, 12)]
        + [{"i": "SYN_RUR", "visit": v} for v in range(2, 9)]
        + [{"i": "SYN_RUR", "visit": 9}]  # single leakage cell in rural slot 9
    )
    own = pd.DataFrame([{"i": "SYN_RUR", "visit": 2}])
    strata = {"SYN_URB": "Urban", "SYN_RUR": "Rural"}

    grid = audit.normalize_per_visit_cover(
        cover, households=["SYN_URB", "SYN_RUR", "SYN_UNM"], visit_range=range(2, 12)
    )
    res = audit.cross_tabulate_visit_status_vs_food(
        grid, pur, own, strata=strata, slot_split_visit=8
    )
    ct = res["crosstab"]
    # Rural slots > 8 are isolated under ("Rural", "v_gt_8", "blank_undated")
    assert int(ct.loc[("Rural", "v_gt_8", "blank_undated"), "n_slots"]) == 3
    assert int(ct.loc[("Rural", "v_gt_8", "blank_undated"), "pur_pos"]) == 1
    assert int(ct.loc[("Urban", "v_gt_8", "complete_dated"), "n_slots"]) == 3
    assert int(ct.loc[("Unmatched", "v_le_8", "no_cover_hh"), "n_slots"]) == 7


def test_synthetic_hh_summary_glss7_style_both_directions():
    """Verify binary hhstatus x visit-count cross-tabulation (GLSS7 pattern)."""
    cover_hh = pd.DataFrame(
        [
            {"i": "SYN_C6", "cover_status": "all_7_visits_completed"},
            {"i": "SYN_C3", "cover_status": "all_7_visits_completed"},
            {"i": "SYN_C0", "cover_status": "all_7_visits_completed"},
            {"i": "SYN_N6", "cover_status": "not_all_visits_completed"},
            {"i": "SYN_N0", "cover_status": "not_all_visits_completed"},
        ]
    )
    pur_counts = {"SYN_C6": 6, "SYN_C3": 3, "SYN_N6": 6}
    own_counts = {"SYN_C6": 4, "SYN_N6": 6}

    res = audit.cross_tabulate_hh_summary_vs_food(
        cover_hh,
        pur_counts,
        own_counts,
        scheduled_asks=6,
        accepted_statuses=("all_7_visits_completed",),
    )
    d1 = res["direction_1_accepted_zero_or_short_food"]
    assert d1["accepted_households"] == 3
    assert d1["pur_zero_on_accepted"] == 1  # SYN_C0
    assert d1["pur_short_on_accepted"] == 2  # SYN_C3 + SYN_C0
    assert d1["either_zero_on_accepted"] == 1  # SYN_C0

    d2 = res["direction_2_food_on_non_accepted"]
    assert d2["non_accepted_households"] == 2
    assert d2["pur_pos_on_non_accepted"] == 1  # SYN_N6
    assert d2["pur_full_schedule_on_non_accepted"] == 1  # SYN_N6 has all 6 visits!
    assert d2["own_full_schedule_on_non_accepted"] == 1


def test_synthetic_pre_ruling_refusal_rules_separate_purchased_and_produced():
    """Verify pre-ruling eligibility refuses/degrades purchased & produced separately."""
    # 1. Wave without per-visit status & separate own-prod recall (1987-88 / 1988-89)
    e_early = audit.evaluate_pre_ruling_exposure_eligibility(
        None,
        wave_evidence_tier="round_dates_only_no_visit_result",
        own_prod_separate_recall=True,
        households=["SYN_1", "SYN_2"],
    )
    assert e_early["purchased"] == {audit.VERDICT_REFUSE_NO_VISIT_STATUS: 2}
    assert e_early["produced"] == {audit.VERDICT_REFUSE_SEPARATE_RECALL: 2}

    # 2. Multi-visit status-bearing wave: one HH has partial visit 3 with pur>0 & own=0
    cover = pd.DataFrame(
        [
            {"i": "SYN_FULL", "visit": 2, "result": 1, "dated": True},
            {"i": "SYN_FULL", "visit": 3, "result": 1, "dated": True},
            {"i": "SYN_ASYM", "visit": 2, "result": 1, "dated": True},
            {"i": "SYN_ASYM", "visit": 3, "result": 2, "dated": True},
            {"i": "SYN_MISS", "visit": 2, "result": 1, "dated": True},
        ]
    )
    grid = audit.normalize_per_visit_cover(
        cover, households=["SYN_FULL", "SYN_ASYM", "SYN_MISS", "SYN_ABS"], visit_range=[2, 3]
    )
    pur = pd.DataFrame(
        [
            {"i": "SYN_FULL", "visit": 2},
            {"i": "SYN_ASYM", "visit": 3},  # positive purchase on partial visit 3!
        ]
    )
    own = pd.DataFrame([{"i": "SYN_FULL", "visit": 2}])  # zero own-prod on SYN_ASYM v3
    ct = audit.cross_tabulate_visit_status_vs_food(grid, pur, own)
    elig = audit.evaluate_pre_ruling_exposure_eligibility(
        ct["slot_frame"], wave_evidence_tier="per_visit_long_partb_and_parta_grid"
    )

    assert elig["purchased"] == {
        audit.VERDICT_ELIGIBLE_FULL_COMPLETE: 1,
        audit.VERDICT_REFUSE_COVER_ABSENT_HH: 1,
        audit.VERDICT_REFUSE_MISSING_OR_BLANK_SLOT: 1,
        audit.VERDICT_REFUSE_NON_ACCEPTED_WITH_FOOD: 1,  # SYN_ASYM
    }
    assert elig["produced"] == {
        audit.VERDICT_DEGRADE_NON_ACCEPTED_ZERO_FOOD: 1,  # SYN_ASYM has 0 own-prod on partial v3
        audit.VERDICT_ELIGIBLE_FULL_COMPLETE: 1,
        audit.VERDICT_REFUSE_COVER_ABSENT_HH: 1,
        audit.VERDICT_REFUSE_MISSING_OR_BLANK_SLOT: 1,
    }

    # 3. Stratified wave (1991-92) refused wholesale pending #1083
    e_strat = audit.evaluate_pre_ruling_exposure_eligibility(
        ct["slot_frame"],
        wave_evidence_tier="per_visit_wide_partial_result_stratified",
        stratified_schedule=True,
    )
    assert e_strat["purchased"] == {audit.VERDICT_REFUSE_STRATIFIED_UNESTABLISHED: 4}
    assert e_strat["produced"] == {audit.VERDICT_REFUSE_STRATIFIED_UNESTABLISHED: 4}


def test_missing_columns_guard():
    with pytest.raises(ValueError, match="missing required columns"):
        audit.normalize_per_visit_cover(
            pd.DataFrame({"i": ["SYN_1"]}), households=["SYN_1"], visit_range=[2]
        )


# ---------------------------------------------------------------------------
# Zero cache-hash coupling proof (AST + _BUILD_TRANSFORMS + deterministic hash)
# ---------------------------------------------------------------------------


class TestZeroCacheHashCoupling:
    def test_audit_module_unimported_and_unregistered_in_build_transforms(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_ghanalss_visit_status_audit"
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if target in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Unexpected production import(s) of {target}: {importers}"

        # Unpack every registered build transform and check its full closure.
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            assert target not in name
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0
            assert not any(target in part for part in parts), (
                f"Audit module leaked into _BUILD_TRANSFORMS closure of {name}"
            )

    def test_ghanalss_table_and_wave_hashes_are_deterministic_64_hex(self):
        gh = Country("GhanaLSS", preload_panel_ids=False)
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for table in ("sample", "food_acquired", "interview_date"):
            h1 = gh._table_cache_hash(table, gh.waves)
            h2 = gh._table_cache_hash(table, gh.waves)
            assert hex64.match(h1), f"{table} country hash not 64-hex: {h1!r}"
            assert h1 == h2
        for wave_name in audit.GHANALSS_WAVES:
            wave_obj = gh[wave_name]
            for table in ("sample", "food_acquired", "interview_date"):
                wh1 = wave_obj._input_hash(table)
                wh2 = wave_obj._input_hash(table)
                assert hex64.match(wh1), f"{wave_name}/{table} wave hash not 64-hex: {wh1!r}"
                assert wh1 == wh2


# ---------------------------------------------------------------------------
# Held-data L1 7-wave inventory assertions (aggregate counts only, zero HH IDs)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def held_ghanalss_audit():
    return audit.audit_ghanalss_visit_status_all_waves()


@pytest.mark.requires_s3
class TestGH1951HeldGhanaLSSSevenWaveAudit:
    def test_1987_88_glss1_round_dates_only_and_cover_gaps(self, held_ghanalss_audit):
        w = held_ghanalss_audit["waves"]["1987-88"]
        assert w["evidence_tier"] == "round_dates_only_no_visit_result"
        assert w["dct_var_count"] == 50
        assert w["n_cover_hh"] == 3147
        assert w["n_pur_pos_hh"] == 3122
        assert w["n_own_pos_hh"] == 2272
        assert w["n_food_hh_missing_cover"] == 2
        assert w["gap_median_days"] == 14.0
        assert w["gap_same_day_count"] == 336
        assert w["gap_outside_7_21_count"] == 410
        assert w["gap_negative_count"] == 16

        d1 = w["hh_crosstab"]["direction_1_accepted_zero_or_short_food"]
        d2 = w["hh_crosstab"]["direction_2_food_on_non_accepted"]
        assert d1["accepted_households"] == 3134
        assert d1["pur_zero_on_accepted"] == 15
        assert d1["either_zero_on_accepted"] == 8
        assert d2["pur_pos_on_non_accepted"] == 3
        assert w["pre_ruling_eligibility"] == {
            "purchased": {audit.VERDICT_REFUSE_NO_VISIT_STATUS: 3149},
            "produced": {audit.VERDICT_REFUSE_SEPARATE_RECALL: 3149},
        }

    def test_1988_89_glss2_y00b_section12_result_and_food_crosstab(self, held_ghanalss_audit):
        w = held_ghanalss_audit["waves"]["1988-89"]
        assert w["evidence_tier"] == "section_result_only"
        assert w["dct_y00a_var_count"] == 50
        assert w["dct_y00b_var_count"] == 16
        assert w["n_y00a_hh"] == 3194
        assert w["n_y00b_s12_hh"] == 3186
        assert w["n_pur_pos_hh"] == 3185
        assert w["n_own_pos_hh"] == 2438
        assert w["n_food_hh_missing_y00a"] == 2
        assert w["n_food_hh_missing_y00b_s12"] == 3

        d1 = w["hh_crosstab"]["direction_1_accepted_zero_or_short_food"]
        d2 = w["hh_crosstab"]["direction_2_food_on_non_accepted"]
        assert d1["accepted_households"] == 3088
        assert d1["pur_zero_on_accepted"] == 4
        assert d1["either_zero_on_accepted"] == 3
        assert d2["pur_pos_on_non_accepted"] == 101
        assert d2["own_pos_on_non_accepted"] == 82
        assert w["pre_ruling_eligibility"] == {
            "purchased": {audit.VERDICT_REFUSE_NO_VISIT_STATUS: 3196},
            "produced": {audit.VERDICT_REFUSE_SEPARATE_RECALL: 3196},
        }

    def test_1991_92_glss3_stratified_s0b_blank_vr_and_11_urban_8v_clusters(
        self, held_ghanalss_audit
    ):
        w = held_ghanalss_audit["waves"]["1991-92"]
        assert w["n_s0a_hh"] == 4552
        assert w["n_s0b_hh"] == 4522
        assert w["n_pov_gh_hh"] == 4523
        assert w["n_s0a_absent_from_pov_gh"] == 29
        assert w["n_s0a_absent_from_s0b"] == 30
        assert w["n_food_hh_absent_from_s0b"] == 1
        assert w["n_urban_clusters_total"] == 100
        assert w["n_urban_clusters_on_8v_rural_schedule"] == 11
        assert w["n_urban_hh_on_8v_rural_schedule"] == 110
        assert w["step_gaps_by_schedule_group"]["Urban_11v"]["median_step_days"] == 3.0
        assert w["step_gaps_by_schedule_group"]["Urban_8v"]["median_step_days"] == 2.0
        assert w["step_gaps_by_schedule_group"]["Rural"]["median_step_days"] == 2.0
        assert w["rural_slots_9_11_pur_pos"] == 9
        assert w["rural_slots_9_11_own_pos"] == 14

        d1 = w["visit_crosstab"]["direction_1_accepted_zero_food"]
        d2 = w["visit_crosstab"]["direction_2_food_without_accepted"]
        assert d1["accepted_dated_slots"] == 23053
        assert d1["pur_zero_on_accepted_dated"] == 334
        assert d1["either_zero_on_accepted_dated"] == 70
        assert d2["pur_pos_on_blank_status"] == 12622
        assert d2["own_pos_on_blank_status"] == 3604
        assert d2["pur_pos_on_missing_cover_or_slot"] == 7
        assert w["pre_ruling_eligibility"] == {
            "purchased": {audit.VERDICT_REFUSE_STRATIFIED_UNESTABLISHED: 4552},
            "produced": {audit.VERDICT_REFUSE_STRATIFIED_UNESTABLISHED: 4552},
        }

    def test_1998_99_glss4_shifted_sec0b_conflicts_and_recall_gaps(self, held_ghanalss_audit):
        w = held_ghanalss_audit["waves"]["1998-99"]
        assert w["n_sec0a_hh"] == 5998
        assert w["n_sec0b_hh"] == 5998
        assert w["n_sec0c_hh"] == 5996
        assert w["n_sec0a_minus_sec0b"] == 10
        assert w["n_sec0b_minus_sec0a"] == 10
        assert w["n_sec0b_null_visitcd"] == 8
        assert w["n_sec0b_dup_pairs"] == 149
        assert w["n_sec0b_dup_hh"] == 148
        assert w["sec0c_vs_sec0b_overlap"]["date_shifted_plus_5d"] == 2450
        assert w["sec0c_vs_sec0b_overlap"]["result_disagree"] == 177

        d1 = w["visit_crosstab"]["direction_1_accepted_zero_food"]
        d2 = w["visit_crosstab"]["direction_2_food_without_accepted"]
        assert d1["accepted_dated_slots"] == 33527
        assert d1["pur_zero_on_accepted_dated"] == 135
        assert d1["either_zero_on_accepted_dated"] == 91
        assert d2["pur_pos_on_missing_cover_or_slot"] == 2125
        assert d2["pur_pos_on_partial"] == 219
        assert d2["pur_pos_on_discontinued_or_na"] == 37
        assert d2["pur_pos_on_dup_slot"] == 123

        v7 = w["visit7_pattern_crosstab"]
        assert int(v7.loc["v1_to_6_only", "n_hh"]) == 1902
        assert int(v7.loc["v1_to_6_only", "pur_pos"]) == 1892

    def test_2005_06_glss5_secb2_grid_and_partb_absent_hhs(self, held_ghanalss_audit):
        w = held_ghanalss_audit["waves"]["2005-06"]
        assert w["n_sec0_hh"] == 8687
        assert w["n_secb2_hh"] == 8639
        assert w["n_sec0_minus_secb2"] == 48
        assert w["n_secb2_dup_pairs"] == 78
        assert w["n_secb1_dup_pairs"] == 157
        assert w["n_food_hh_absent_from_secb2"] == 0

        d1 = w["visit_crosstab"]["direction_1_accepted_zero_food"]
        d2 = w["visit_crosstab"]["direction_2_food_without_accepted"]
        assert d1["accepted_dated_slots"] == 85185
        assert d1["pur_zero_on_accepted_dated"] == 1163
        assert d1["either_zero_on_accepted_dated"] == 718
        assert d2["pur_pos_on_missing_cover_or_slot"] == 142
        assert d2["pur_pos_on_partial"] == 652
        assert d2["pur_pos_on_discontinued_or_na"] == 6
        assert d2["pur_pos_on_dup_slot"] == 77

    def test_2012_13_glss6_secb2_grid_and_discontinued_food_rows(self, held_ghanalss_audit):
        w = held_ghanalss_audit["waves"]["2012-13"]
        assert w["n_g6loc_hh"] == 16772
        assert w["n_secb2_hh"] == 16772
        assert w["n_secb2_dup_pairs"] == 1
        assert w["n_food_hh_absent_from_secb2"] == 0

        d1 = w["visit_crosstab"]["direction_1_accepted_zero_food"]
        d2 = w["visit_crosstab"]["direction_2_food_without_accepted"]
        assert d1["accepted_dated_slots"] == 99981
        assert d1["pur_zero_on_accepted_dated"] == 382
        assert d1["either_zero_on_accepted_dated"] == 240
        assert d2["pur_pos_on_partial"] == 513
        assert d2["pur_pos_on_discontinued_or_na"] == 66
        assert d2["own_pos_on_discontinued_or_na"] == 33
        assert d2["pur_pos_on_blank_status"] == 15
        assert d2["pur_pos_on_missing_cover_or_slot"] == 2

    def test_2016_17_glss7_hhstatus_only_and_both_directions(self, held_ghanalss_audit):
        w = held_ghanalss_audit["waves"]["2016-17"]
        assert w["n_g7sec0_hh"] == 14009
        assert w["n_intake_undated_hh"] == 1
        assert w["n_hhstatus_all_7"] == 13791
        assert w["n_hhstatus_not_all_7"] == 218
        assert w["n_food_hh_absent_from_g7sec0"] == 0

        d1 = w["hh_crosstab"]["direction_1_accepted_zero_or_short_food"]
        d2 = w["hh_crosstab"]["direction_2_food_on_non_accepted"]
        assert d1["accepted_households"] == 13791
        assert d1["pur_zero_on_accepted"] == 18
        assert d1["pur_short_on_accepted"] == 603
        assert d1["either_zero_on_accepted"] == 12
        assert d2["non_accepted_households"] == 218
        assert d2["pur_pos_on_non_accepted"] == 151
        assert d2["pur_full_schedule_on_non_accepted"] == 5
        assert d2["own_full_schedule_on_non_accepted"] == 5
        assert d2["either_pos_on_non_accepted"] == 152

    def test_recall_yml_config_comment_protocols_verified_on_held_cover_files(
        self, held_ghanalss_audit
    ):
        rc = held_ghanalss_audit["recall_config_comment_verification"]
        for wave in ("1998-99", "2012-13"):
            assert rc[wave]["recall_yml_basis"] == "config-comment"
            assert rc[wave]["recall_yml_days"] == 5.0
            assert rc[wave]["recall_yml_n_asks"] == 6
        assert rc["1998-99"]["measured_gaps"]["sec0b_median_days"] == 5.0
        assert rc["1998-99"]["measured_gaps"]["sec0b_exact_5d_share"] > 0.96
        assert rc["1998-99"]["measured_gaps"]["sec0c_median_days"] == 5.0
        assert rc["1998-99"]["measured_gaps"]["sec0c_exact_5d_share"] > 0.98
        assert rc["2012-13"]["measured_gaps"]["secb2_median_days"] == 5.0
        assert rc["2012-13"]["measured_gaps"]["secb2_exact_5d_share"] > 0.95
