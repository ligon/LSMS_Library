"""GH #1598: Pre-wiring & construction audit tests for Togo & Côte d'Ivoire NSU food weights.

Offline tests verify:
- ``poids_moyen`` / ``poids_median`` swap detection (both swapped Burkina-style and
  unswapped arithmetic-mean Togo-style tables);
- 2-stage (stratum median -> national median) vs 1-stage pooled market-weighing
  aggregation;
- ``(unite_corr, taille_corr)`` vs raw ``(uniteID, tailleID)`` key reconciliation;
- ``id_2018`` donor linkage vs normalized ``(product, unit, size)`` label join;
- ``poids`` vs ``ipoids`` peer-median diagnostic;
- AST + ``_BUILD_TRANSFORMS`` + deterministic 64-hex zero-hash-coupling proof.

``@pytest.mark.requires_s3`` tests verify every empirical Togo (``29,685`` rows,
``1,246`` keys, ``2018`` + ``2021-22``) and Côte d'Ivoire (``53,078`` rows,
4 construction dimensions, ``2018-19`` + ``2021-22``) finding directly against
the projected L1 data, with zero real household identifiers.
"""
from __future__ import annotations

import ast
import pathlib
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _ehcvm_togo_civ_nsu_audit as audit


HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


class TestOfflineAuditLogic:
    def test_detect_mean_median_swap_raw_unswapped_mean_vs_swapped_preaggregated(self):
        # Mode 1: Togo-like raw weighings where poids_moyen is a true arithmetic mean
        raw = pd.DataFrame(
            {
                "produitID": [1, 1, 1, 2, 2, 2, 3, 3, 3],
                "uniteID": [143] * 9,
                "tailleID": [1] * 9,
                "poids": [0.100, 0.101, 0.103, 0.200, 0.202, 0.205, 0.300, 0.301, 0.306],
            }
        )
        raw["poids_moyen"] = raw.groupby(["produitID", "uniteID", "tailleID"])["poids"].transform(
            "mean"
        )
        res_raw = audit.detect_mean_median_swap(
            raw,
            summary_col="poids_moyen",
            raw_col="poids",
            median_col="poids_median",
            sd_col="poids_sd",
            summary_to_grams=1000.0,
        )
        assert res_raw["mode"] == "raw_weighings"
        assert res_raw["has_poids_median_col"] is False
        assert res_raw["has_poids_sd_col"] is False
        assert res_raw["summary_matches_mean"] is True
        assert res_raw["labels_swapped"] is False
        assert res_raw["empirical_median_half_int_share"] == pytest.approx(1.0)
        assert res_raw["summary_half_int_share"] == pytest.approx(0.0)

        # Mode 2: Burkina-like pre-aggregated table where poids_moyen & poids_median are swapped
        pre = pd.DataFrame(
            {
                "poids_sd": [12.3, 45.1, 8.2, 0.0],
                "poids_moyen": [100.0, 250.5, 420.0, 500.0],  # half-integers -> actually median
                "poids_median": [103.33, 261.17, 428.71, 500.0],  # decimals -> actually mean
            }
        )
        res_pre = audit.detect_mean_median_swap(
            pre,
            summary_col="poids_moyen",
            raw_col=None,
            median_col="poids_median",
            sd_col="poids_sd",
            summary_to_grams=1.0,
        )
        assert res_pre["mode"] == "pre_aggregated"
        assert res_pre["labels_swapped"] is True
        assert res_pre["summary_half_int_share"] == pytest.approx(1.0)
        assert res_pre["median_col_half_int_share"] == pytest.approx(0.0)

    def test_aggregate_nsu_weighings_two_stage_vs_one_stage_and_source_filter(self):
        # Stratum A has 5 weighings of 100g; Stratum B has 1 weighing of 500g; Stratum C has 1 of 600g.
        # 1-stage pooled median = median([100,100,100,100,100,500,600]) = 100g = 0.1 kg.
        # 2-stage stratum median = median([100, 500, 600]) = 500g = 0.5 kg.
        df = pd.DataFrame(
            {
                "produitID": [1] * 8,
                "uniteID": [143] * 8,
                "tailleID": [2] * 8,
                "stratum": ["A", "A", "A", "A", "A", "B", "C", "D"],
                "poids": [100.0, 100.0, 100.0, 100.0, 100.0, 500.0, 600.0, 9999.0],
                "source": ["main"] * 7 + ["comp_2018"],
            }
        )
        w1 = audit.aggregate_nsu_weighings(
            df,
            weight="poids",
            per_kg=1000.0,
            two_stage=False,
            source_col="source",
            exclude_sources=("comp_2018",),
        )
        w2 = audit.aggregate_nsu_weighings(
            df,
            weight="poids",
            strata=("stratum",),
            per_kg=1000.0,
            two_stage=True,
            source_col="source",
            exclude_sources=("comp_2018",),
        )
        assert w1.loc[(1, 143, 2)] == pytest.approx(0.1)
        assert w2.loc[(1, 143, 2)] == pytest.approx(0.5)
        cmp = audit.compare_weight_series(w1, w2)
        assert cmp["shared_keys"] == 1
        assert cmp["median_ratio"] == pytest.approx(0.2)

    def test_reconcile_corr_keys_raw_vs_corrected_and_s21_coverage(self):
        df = pd.DataFrame(
            {
                "produitID": [1, 1, 2, 3],
                "uniteID": [109, 109, 129, 149],
                "tailleID": [3, 3, 2, 8],
                "unite_corr": [np.nan, 109.0, 139.0, np.nan],
                "taille_corr": [np.nan, 2.0, np.nan, 9.0],
            }
        )
        # s07b has (1,109,3), (2,139,2) [gained], and (3,149,8) [lost by corr]
        s21_keys = {(1, 109, 3), (2, 139, 2), (3, 149, 8)}
        rec = audit.reconcile_corr_keys(df, s21_keys)
        assert rec["unite_corr_nonnull"] == 2
        assert rec["unite_corr_differs"] == 1
        assert rec["taille_corr_nonnull"] == 2
        assert rec["taille_corr_differs"] == 2
        assert rec["either_corr_differs"] == 3
        assert rec["s21_keys_matched_raw"] == 2
        assert rec["s21_keys_matched_corr"] == 2
        assert rec["s21_keys_gained_by_corr"] == [(2, 139, 2)]
        assert rec["s21_keys_lost_by_corr"] == [(3, 149, 8)]
        assert rec["moved_rows_raw_in_s21"] == 2
        assert rec["moved_rows_corr_in_s21"] == 1

    def test_compare_id2018_vs_label_join_catches_code_and_size_divergences(self):
        # 2018 triplets:
        # (14, 139, 1) -> 2018 code 14 is Wheat Flour (walk maps 14 -> 16), size 1 Petit -> 2
        # (4, 109, 2)  -> 2018 code 4 is Rice (walk maps 4 -> 4), size 2 Moyen -> 3
        # (18, 303, 1) -> 2018 unit 303 Cuvette -> 316, product 18 -> 22, size 1 -> 2
        s18_triplets = {(14, 139, 1), (4, 109, 2), (18, 303, 1)}
        walk = pd.DataFrame(
            {"wave_code": [14, 4, 18], "table_code": [16, 4, 22], "tier": ["label"] * 3}
        )
        unit_map = {139: 139, 109: 109, 303: 316}
        size_map = {0: 0, 1: 2, 2: 3, 3: 4}
        nsu = pd.DataFrame(
            {
                # Row 0: exact match across all 3 (p=4, u=109, z=3)
                # Row 1: same-code product bug (14 -> 14 instead of 16) + unshifted size (1 instead of 2)
                # Row 2: moved unit matched (303 -> 316), product matched (18 -> 22), size matched (1 -> 2)
                # Row 3: empty id_2018 (principal 2021 row)
                "id_2018": ["41092", "141391", "183031", ""],
                "produitID": [4, 14, 22, 1],
                "uniteID": [109, 139, 316, 100],
                "tailleID": [3, 1, 2, 0],
            }
        )
        res = audit.compare_id2018_vs_label_join(
            nsu,
            s18_triplets,
            walk=walk,
            unit_map_18_to_21=unit_map,
            size_map_18_to_21=size_map,
        )
        assert res["rows_with_id_2018"] == 3
        assert res["distinct_id_2018"] == 3
        assert res["parsed_pairs"] == 3
        assert res["product_agree"] == 2
        assert res["product_diverge"] == 1
        assert res["product_diverge_same_code"] == 1
        assert res["unit_agree"] == 3
        assert res["size_agree"] == 2
        assert res["size_diverge"] == 1
        assert res["all_three_agree"] == 2

    def test_audit_poids_vs_ipoids_identifies_cleaner_weight_column(self):
        df = pd.DataFrame(
            {
                "produitID": [1] * 6,
                "uniteID": [147] * 6,
                "tailleID": [3] * 6,
                "poids": [1000.0, 1010.0, 990.0, 1020.0, 1875.0, 500.0],
                "ipoids": [1000.0, 1010.0, 990.0, 10200.0, 1875000.0, np.nan],
            }
        )
        res = audit.audit_poids_vs_ipoids(df)
        assert res["poids_nonnull"] == 6
        assert res["ipoids_null"] == 1
        assert res["differ"] == 2
        assert res["poids_closer_to_peer"] == 2
        assert res["ipoids_closer_to_peer"] == 0
        assert res["ipoids_gt_100kg"] == 1
        assert res["poids_gt_100kg"] == 0
        assert res["power_of_10_counts"]["10.0"] == 1
        assert res["power_of_10_counts"]["1000.0"] == 1

    def test_audit_module_not_imported_by_runtime_or_country_builders(self):
        """AST zero-import proof: no runtime file or country builder imports this audit."""
        pkg_root = pathlib.Path(audit.__file__).resolve().parent
        target = "_ehcvm_togo_civ_nsu_audit"
        importers = []
        for py in pkg_root.rglob("*.py"):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(target in alias.name for alias in node.names):
                        importers.append(str(py))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    names = [alias.name for alias in node.names]
                    if target in mod or target in names:
                        importers.append(str(py))
        assert importers == [], f"Runtime code must not import {target}: {importers}"

    def test_zero_build_transforms_and_deterministic_64hex_cache_hashes(self):
        """Zero-hash-coupling proof: _BUILD_TRANSFORMS excludes audit module and
        Togo/CotedIvoire cache hashes are valid deterministic 64-hex digests."""
        import lsms_library as ll
        from lsms_library import _build_registry as reg

        target_mod = "lsms_library._ehcvm_togo_civ_nsu_audit"
        for qn, (fn, _tables) in reg._BUILD_TRANSFORMS.items():
            assert target_mod not in qn
            parts = reg._closure_parts(fn, set())
            assert not any(target_mod in p for p in parts), f"Build closure reaches {target_mod}: {qn}"
        for ep in reg.registered_entry_points():
            parts = reg._closure_parts(ep, set())
            assert not any(target_mod in p for p in parts), f"Entry point reaches {target_mod}: {ep}"

        for country_name, expected_waves in (
            ("Togo", ("2018", "2021-22")),
            ("CotedIvoire", ("2018-19", "2021-22")),
        ):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                co = ll.Country(country_name)
            h1 = co._table_cache_hash("food_acquired", co.waves)
            h2 = co._table_cache_hash("food_acquired", co.waves)
            assert HEX64_RE.match(h1) and h1 == h2
            for wave in expected_waves:
                wh1 = co[wave]._input_hash("food_acquired")
                wh2 = co[wave]._input_hash("food_acquired")
                assert HEX64_RE.match(wh1) and wh1 == wh2


@pytest.mark.requires_s3
# nightly: about 120 literals from _ehcvm_togo_civ_nsu_audit, which TestOfflineAuditLogic proves
# is imported by no runtime module. Served EHCVM weights are checked per pull request by
# test_ehcvm_unit_weights and test_published_food_weights; the audit logic by
# TestOfflineAuditLogic.
@pytest.mark.nightly
class TestHeldDataGH1598TogoAndCotedIvoire:
    @pytest.fixture(scope="class")
    def results(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return audit.run_full_audit()

    def test_togo_nsu_inventory_swap_check_strata_and_spread(self, results):
        inv = results["Togo"]["inventory"]
        assert inv["n_rows"] == 29685
        assert inv["n_columns"] == 18
        assert inv["n_interviews"] == 2805
        assert inv["n_unique_keys"] == 1246
        assert inv["n_regions"] == 6
        assert inv["n_milieux"] == 2
        assert inv["n_region_milieu_strata"] == 11
        assert inv["n_s00q06_strata"] == 12
        assert inv["lome_s00q06_counts"] == {61: 5637, 62: 2633}
        assert inv["poids_nonpositive"] == 0
        assert inv["q110a_nonpositive"] == 0
        assert inv["poids_vs_q110a_div1000_max_diff"] < 1e-5
        assert inv["kg_unit100_rows"] == 818
        assert inv["kg_unit100_median_kg"] == pytest.approx(1.0)
        assert inv["litre_unit101_rows"] == 504
        assert inv["litre_unit101_median_kg"] == pytest.approx(1.0)

        # poids_moyen is a genuine arithmetic mean, NOT swapped like Burkina Faso
        swap = inv["mean_median_swap_check"]
        assert swap["has_poids_median_col"] is False
        assert swap["has_poids_sd_col"] is False
        assert swap["n_spread_keys"] == 1048
        assert swap["summary_matches_mean"] is True
        assert swap["labels_swapped"] is False
        assert swap["summary_half_int_share"] < 0.30
        assert swap["empirical_median_half_int_share"] > 0.99

        # 1-stage vs 2-stage agreement (697/1246 on exact float64 q110a; 698 on float32 poids)
        cmp_12 = inv["comparisons"]["med1_vs_med2_reg_mil"]
        assert cmp_12["shared_keys"] == 1246
        assert cmp_12["within_1pct"] == 697

        # Spread & inversions & stated mass
        assert inv["spread_raw"]["several_scales_cells"] == 49
        assert inv["spread_raw"]["inverted_pairs"] == 0
        assert inv["spread_2stage_s00q06"]["several_scales_cells"] == 4
        assert inv["spread_2stage_s00q06"]["inverted_pairs"] == 0
        stated = inv["stated_mass"]
        assert len(stated) == 3
        assert not stated["overruled"].any()

        # Contradiction with Togo/_/CONTENTS.org:444: code 114 IS labelled 'Caisse' in 2021-22
        assert inv["code_114_labels"] == {"nsu_uniteID": "Caisse", "s21_s07bq03b": "Caisse"}

    def test_togo_crosswalk_coverage_and_simulation(self, results):
        cw = results["Togo"]["crosswalk_2018"]
        assert cw["observed_products_2018"] == 138
        assert cw["matched_products_2018"] == 118
        assert len(cw["unmatched_products_2018"]) == 20
        assert 120 in cw["unmatched_products_2018"]  # Gingembre
        # Stem-tier trap: 49 Fromage local -> 57 Fromage (3.4x–5.8x heavier than 119 on Sachet/Tas; 0.79x on Unité Petit)
        assert cw["non_label_entries"][49] == ("stem", (57,))
        ratios = cw["fromage_57_over_119_ratios"]
        assert ratios[(139, 1)] == pytest.approx(3.411, abs=0.01)
        assert ratios[(143, 1)] == pytest.approx(5.814, abs=0.01)
        assert ratios[(143, 2)] == pytest.approx(5.177, abs=0.01)
        assert ratios[(147, 1)] == pytest.approx(0.789, abs=0.01)

        cov = results["Togo"]["raw_s07b_coverage"]
        assert cov["2021-22"]["non_metric_matched"] == 99380
        assert cov["2021-22"]["non_metric_match_pct"] == pytest.approx(99.34, abs=0.05)
        assert cov["2018"]["non_metric_matched"] == 87027
        assert cov["2018"]["non_metric_match_pct"] == pytest.approx(85.46, abs=0.05)

        al = results["Togo"]["row_alignment"]
        assert al["sim_uniq_aligned"] == al["fa_matched_row_pos"] == 219735

        sim = results["Togo"]["simulation"].set_index(["scenario", "wave"])
        assert sim.loc[("baseline_ladder", "2018"), "total_kg"] == pytest.approx(68062.04, abs=0.5)
        assert sim.loc[("baseline_ladder", "2021-22"), "total_kg"] == pytest.approx(58742.60, abs=0.5)
        for scen in ("poids_moyen", "med1_raw", "med2_reg_mil", "med2_s00q06"):
            assert int(sim.loc[(scen, "2018"), "survey_kg_rows"]) == 86965
            assert int(sim.loc[(scen, "2021-22"), "survey_kg_rows"]) == 96895
        # Medians sit tightly together; arithmetic mean poids_moyen is ~1.7% higher
        assert sim.loc[("med1_raw", "2021-22"), "total_kg"] == pytest.approx(121445.37, abs=1.0)
        assert sim.loc[("med2_reg_mil", "2021-22"), "total_kg"] == pytest.approx(121381.37, abs=1.0)
        assert sim.loc[("poids_moyen", "2021-22"), "total_kg"] > sim.loc[("med1_raw", "2021-22"), "total_kg"]

    def test_civ_nsu_inventory_poids_vs_ipoids_and_corr(self, results):
        inv = results["CotedIvoire"]["inventory"]
        assert inv["n_rows"] == 53078
        assert inv["n_columns"] == 48
        assert inv["source_counts"] == {
            "nsu_principal_2021": 46825,
            "nsu_complement_2018": 5666,
            "nsu_complement_2021": 587,
        }
        assert inv["n_regions"] == 33
        assert inv["n_milieux"] == 2
        assert inv["n_strata_reg_mil"] == 66

        pvi = inv["poids_vs_ipoids"]
        assert pvi["poids_nonnull"] == 53078
        assert pvi["poids_positive"] == 53078
        assert pvi["ipoids_nonnull"] == 46823
        assert pvi["ipoids_null"] == 6255
        assert pvi["differ"] == 1508
        assert pvi["poids_closer_to_peer"] == 1158
        assert pvi["poids_closer_share"] > 0.77
        assert pvi["poids_off_gt3x"] == 4
        assert pvi["ipoids_off_gt3x"] == 411
        assert pvi["poids_gt_100kg"] == 8
        assert pvi["ipoids_gt_100kg"] == 33

        # Spread & PMG inversions
        assert inv["spread_poids_pmg"]["several_scales_cells"] == 0
        assert inv["spread_poids_pmg"]["max_scale_ratio"] < 5.0
        assert inv["spread_poids_pmg"]["inverted_pairs"] == 32
        assert inv["spread_poids_pmg"]["inverted_pairs_involving_comp18"] == 27
        assert inv["spread_ipoids_pmg"]["several_scales_cells"] == 175
        stated = inv["stated_mass"]
        assert len(stated) == 5
        assert not stated["overruled"].any()

        # unite_corr / taille_corr reconciliation
        rec = results["CotedIvoire"]["corr_reconciliation"]
        assert rec["unite_corr_nonnull"] == 261
        assert rec["unite_corr_differs"] == 21
        assert rec["taille_corr_nonnull"] == 632
        assert rec["taille_corr_differs"] == 297
        assert rec["either_corr_differs"] == 316
        assert rec["s21_keys_matched_raw"] == 1767
        assert rec["s21_keys_matched_corr"] == 1766
        assert rec["s21_keys_lost_by_corr"] == [(114, 149, 8)]
        assert rec["s21_keys_gained_by_corr"] == []
        assert rec["moved_rows_corr_in_s21"] == 279 > rec["moved_rows_raw_in_s21"] == 233

    def test_civ_id2018_vs_label_join_and_4dim_simulation(self, results):
        cw = results["CotedIvoire"]["crosswalk_2018"]
        assert cw["observed_products_2018"] == 136
        assert cw["matched_products_2018"] == 125
        assert cw["carried_units_count"] == 39
        assert cw["moved_units"] == {303: 316, 306: 307, 318: 330, 320: 310}
        assert cw["size_shift_2018_to_2021"] == {0: 0, 1: 2, 2: 3, 3: 4, 4: 7, 5: 8, 6: 9}

        idcmp = results["CotedIvoire"]["id2018_vs_label_join"]
        assert idcmp["rows_with_id_2018"] == 5666
        assert idcmp["distinct_id_2018"] == 247
        assert idcmp["distinct_id_2018_in_s18"] == 216
        assert idcmp["parsed_pairs"] == 276
        assert idcmp["product_diverge"] == 124
        assert idcmp["product_diverge_same_code"] == 101
        assert idcmp["size_diverge"] == 140
        assert idcmp["all_three_agree"] == 81

        al = results["CotedIvoire"]["row_alignment"]
        assert al["sim_uniq_aligned"] == al["fa_matched_row_pos"] == 581855

        sim = results["CotedIvoire"]["simulation"].set_index(["scenario", "wave"])
        assert sim.loc[("baseline_ladder", "2018-19"), "total_kg"] == pytest.approx(361326.15, abs=1.0)
        assert sim.loc[("baseline_ladder", "2021-22"), "total_kg"] == pytest.approx(324685.81, abs=1.0)

        # Dim 1: poids beats ipoids on coverage in both waves
        assert int(sim.loc[("poids_raw_2stage_label_moved", "2021-22"), "survey_kg_rows"]) == 251902
        assert int(sim.loc[("ipoids_raw_2stage_label_moved", "2021-22"), "survey_kg_rows"]) == 245846
        assert int(sim.loc[("poids_raw_2stage_label_moved", "2021-22"), "none_with_qty_rows"]) == 0
        assert int(sim.loc[("poids_raw_2stage_label_moved", "2018-19"), "survey_kg_rows"]) == 215140
        assert int(sim.loc[("ipoids_raw_2stage_label_moved", "2018-19"), "survey_kg_rows"]) == 208117

        # Dim 2 & 3: raw vs corr and 2-stage vs 1-stage agree within <0.25% on total kg
        kg_21_r2 = sim.loc[("poids_raw_2stage_label_moved", "2021-22"), "total_kg"]
        kg_21_r1 = sim.loc[("poids_raw_1stage_label_moved", "2021-22"), "total_kg"]
        kg_21_c2 = sim.loc[("poids_corr_2stage_label_moved", "2021-22"), "total_kg"]
        assert abs(kg_21_r1 / kg_21_r2 - 1.0) < 0.0025
        assert abs(kg_21_c2 / kg_21_r2 - 1.0) < 0.001

        # Dim 4: id_2018 covers only 9.25% of 2018-19 vs 72.45% for normalized label join
        assert int(sim.loc[("poids_raw_2stage_id2018_only", "2018-19"), "survey_kg_rows"]) == 27455
        assert sim.loc[("poids_raw_2stage_id2018_only", "2018-19"), "survey_kg_pct"] < 10.0
        assert sim.loc[("poids_raw_2stage_label_moved", "2018-19"), "survey_kg_pct"] > 72.0
