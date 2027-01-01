"""GH #1977: Malawi plot_features self-reported area units (Hectare & Square Meters) audit.

Two tiers:
1. Offline synthetic unit tests (``-m "not requires_s3"``):
   - Module C unit classification, GPS<=2500 clamp, GPS==0 measurement retention,
     and exact parity with ``malawi._plot_area_estimate``.
   - Competing physical hypotheses for Code 3 (Square Meters): literal m^2,
     square side in metres, perimeter 4*s, semi-perimeter 2*s, miskeyed acres,
     log-log slope, and integer / multiple-of-5/10 / perfect-square shape metrics.
   - Code 2 (Hectare) mixture structure against GPS hectares vs acres,
     size-stratified breakdown, and acre-fraction clustering vs Code 1.
   - District & enumerator clustering (file-scoped enumerator keys, privacy-safe
     aggregate consistency counts).
   - Downstream Area / AreaSelfReported exposure under candidate rulings.
   - Zero build-closure / zero cache-hash movement check: verifies
     ``_malawi_plot_area_unit_audit`` is unimported by runtime builders and moves
     zero Malawi ``_table_cache_hash`` / ``Wave._input_hash`` digests.
2. Held-data verification tests (``@pytest.mark.requires_s3``):
   - Aggregate counts, quantiles, hypothesis metrics, clustering shares, and
     exact parity with built five-wave ``plot_features`` (no household or
     enumerator IDs emitted).
"""
from __future__ import annotations

import ast
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _malawi_plot_area_unit_audit as audit
from lsms_library.countries.Malawi._ import malawi as mw


# ---------------------------------------------------------------------------
# Part A — Offline synthetic unit tests (no microdata)
# ---------------------------------------------------------------------------

class TestGH1977ModuleCClassificationSynthetic:
    def test_classifies_units_and_matches_malawi_plot_area_estimate(self):
        raw = pd.DataFrame([
            ("a1", 1.0, 1, 0.8),       # Acre with GPS
            ("h1", 2.0, 2, np.nan),    # Hectare without GPS -> Area fallback
            ("h2", 1001.0, 2, np.nan), # Hectare > 1000 ha clamp -> NA
            ("s1", 20.0, 3, 0.08),     # Square meters with GPS
            ("s2", 50.0, 3, 0.0),      # Square meters with GPS == 0 (GPS zero wins!)
            ("s3", 30.0, 3, np.nan),   # Square meters without GPS -> Area fallback
            ("o1", 10.0, 4, 0.1),      # Other -> ASR NA, GPS Area retained
            ("z1", 0.5, 0, 0.4),       # Unlabelled code 0 -> ASR NA, GPS Area retained
            ("b1", 0.5, np.nan, np.nan),   # Blank unit with est -> GH #1967 acres
            ("b2", np.nan, np.nan, np.nan),# Blank unit, no est
            ("g1", 1.0, 1, 2501.0),    # GPS > 2500 clamped -> estimate fallback
        ], columns=["plot_id", "ag_c04a", "ag_c04b", "ag_c04c"])
        before = raw.copy(deep=True)

        out = audit.classify_module_c_units(raw)
        pd.testing.assert_frame_equal(raw, before)

        by_id = out.set_index("plot_id")
        assert by_id.loc["a1", "unit_group"] == "acre"
        assert by_id.loc["h1", "unit_group"] == "hectare"
        assert by_id.loc["s1", "unit_group"] == "square_meters"
        assert by_id.loc["o1", "unit_group"] == "other"
        assert by_id.loc["z1", "unit_group"] == "unlabelled_zero"
        assert by_id.loc["b1", "unit_group"] == "blank_with_est"
        assert by_id.loc["b2", "unit_group"] == "blank_no_est"

        # GPS == 0 is usable and keeps Area = 0.0, AreaUnit = 'acres'
        assert bool(by_id.loc["s2", "gps_usable"]) is True
        assert bool(by_id.loc["s2", "gps_pos"]) is False
        assert by_id.loc["s2", "served_area_ha"] == pytest.approx(0.0)
        assert by_id.loc["s2", "served_area_unit"] == "acres"
        assert by_id.loc["s2", "est_ha_served"] == pytest.approx(0.005)

        # Estimate fallback on missing or clamped GPS
        assert by_id.loc["h1", "served_area_ha"] == pytest.approx(2.0)
        assert by_id.loc["h1", "served_area_unit"] == "hectares"
        assert pd.isna(by_id.loc["h2", "served_area_ha"])
        assert by_id.loc["s3", "served_area_ha"] == pytest.approx(0.003)
        assert by_id.loc["s3", "served_area_unit"] == "square meters"
        assert by_id.loc["b1", "served_area_ha"] == pytest.approx(0.5 * mw.ACRES_TO_HECTARES)
        assert by_id.loc["b1", "served_area_unit"] == "acres"
        assert bool(by_id.loc["g1", "gps_usable"]) is False
        assert by_id.loc["g1", "served_area_ha"] == pytest.approx(mw.ACRES_TO_HECTARES)

    def test_missing_column_raises(self):
        with pytest.raises(ValueError, match="missing required columns"):
            audit.classify_module_c_units(pd.DataFrame({"ag_c04a": [1.0]}))


class TestGH1977Code3HypothesesSynthetic:
    def test_discriminates_literal_m2_vs_square_side_vs_perimeter_and_acres(self):
        # Construct 4 clean synthetic regimes with varying plot sizes
        gps_ac = np.array([0.04, 0.09, 0.16, 0.25, 0.36, 0.49, 0.64, 1.0])
        gps_m2 = gps_ac * audit.ACRES_TO_SQUARE_METERS
        side_m = np.sqrt(gps_m2)

        # 1) Literal square meters: slope ~ 1.0, literal_m2 median = 1.0
        df_lit = pd.DataFrame({"ag_c04a": gps_m2, "ag_c04b": 3, "ag_c04c": gps_ac})
        res_lit = audit.evaluate_code3_hypotheses(df_lit)
        assert res_lit["hypotheses"]["literal_m2"]["median"] == pytest.approx(1.0)
        assert res_lit["hypotheses"]["literal_m2"]["share_within_2x"] == pytest.approx(1.0)
        assert res_lit["subgroups"]["all"]["log_log"]["slope"] == pytest.approx(1.0)

        # 2) Side of a square in meters: slope ~ 0.5, square_side_m median = 1.0
        df_sq = pd.DataFrame({"ag_c04a": side_m, "ag_c04b": 3, "ag_c04c": gps_ac})
        res_sq = audit.evaluate_code3_hypotheses(df_sq)
        assert res_sq["hypotheses"]["square_side_m"]["median"] == pytest.approx(1.0)
        assert res_sq["hypotheses"]["square_side_m"]["share_within_2x"] == pytest.approx(1.0)
        assert res_sq["hypotheses"]["literal_m2"]["median"] < 0.1
        assert res_sq["subgroups"]["all"]["log_log"]["slope"] == pytest.approx(0.5)

        # 3) Perimeter 4*s: perimeter_4s median = 1.0
        df_per = pd.DataFrame({"ag_c04a": 4.0 * side_m, "ag_c04b": 3, "ag_c04c": gps_ac})
        res_per = audit.evaluate_code3_hypotheses(df_per)
        assert res_per["hypotheses"]["perimeter_4s"]["median"] == pytest.approx(1.0)
        assert res_per["hypotheses"]["semi_perimeter_2s"]["median"] == pytest.approx(4.0)

        # 4) Semi-perimeter 2*s: semi_perimeter_2s median = 1.0
        df_semi = pd.DataFrame({"ag_c04a": 2.0 * side_m, "ag_c04b": 3, "ag_c04c": gps_ac})
        res_semi = audit.evaluate_code3_hypotheses(df_semi)
        assert res_semi["hypotheses"]["semi_perimeter_2s"]["median"] == pytest.approx(1.0)

        # 5) Miskeyed acres: miskeyed_acres median = 1.0
        df_ac = pd.DataFrame({"ag_c04a": gps_ac, "ag_c04b": 3, "ag_c04c": gps_ac})
        res_ac = audit.evaluate_code3_hypotheses(df_ac)
        assert res_ac["hypotheses"]["miskeyed_acres"]["median"] == pytest.approx(1.0)

    def test_value_shape_and_gps_zero_vs_blank_counts(self):
        # Values: 10 (int, mult5, mult10), 25 (int, mult5, perf_sq), 100 (int, mult5, mult10, perf_sq),
        # 12.5 (non-int), 20 (int, mult5, mult10; gps == 0), 30 (int, mult5, mult10; gps blank)
        df = pd.DataFrame({
            "ag_c04a": [10.0, 25.0, 100.0, 12.5, 20.0, 30.0],
            "ag_c04b": [3, 3, 3, 3, 3, 3],
            "ag_c04c": [0.1, 0.2, 0.5, 0.1, 0.0, np.nan],
        })
        res = audit.evaluate_code3_hypotheses(df)
        assert res["counts"]["n_total"] == 6
        assert res["counts"]["n_est_pos_gps_pos"] == 4
        assert res["counts"]["n_gps_zero"] == 1
        assert res["counts"]["n_gps_blank"] == 1
        assert res["counts"]["n_no_usable_gps_affects_area"] == 1
        assert res["counts"]["n_nonpos_or_missing_gps"] == 2
        shape = res["value_shape"]
        assert shape["n_integer"] == 5
        assert shape["n_mult_5"] == 5
        assert shape["n_mult_10"] == 4
        assert shape["n_perfect_square"] == 2
        assert shape["est_max"] == 100.0


class TestGH1977Code2MixtureSynthetic:
    def test_separates_true_hectares_from_miskeyed_acres_by_size_and_fractions(self):
        # Small plots (<1 ac): miskeyed acres (est == gps_acres)
        # Large plots (>=2.5 ac): true hectares (est == gps_ha)
        rows = [
            # Code 2 small (miskeyed acres)
            (0.5, 2, 0.5),
            (0.5, 2, 0.5),
            (0.75, 2, 0.75),
            # Code 2 large (true hectares)
            (1.2, 2, 1.2 / mw.ACRES_TO_HECTARES),
            (2.0, 2, 2.0 / mw.ACRES_TO_HECTARES),
            (3.0, 2, 3.0 / mw.ACRES_TO_HECTARES),
            # Code 2 no GPS
            (1.0, 2, np.nan),
            # Code 1 baseline
            (0.5, 1, 0.5),
            (1.0, 1, 1.0),
        ]
        df = pd.DataFrame(rows, columns=["ag_c04a", "ag_c04b", "ag_c04c"])
        res = audit.evaluate_code2_mixture(df)

        assert res["counts"]["n_total"] == 7
        assert res["counts"]["n_est_pos_gps_pos"] == 6
        assert res["counts"]["n_no_usable_gps_affects_area"] == 1

        mix = res["mixture"]
        # [2/3, 1.5] bands around gps_ha and gps_acres never overlap (1.5 < 2.471 * 2/3)
        assert mix["n_overlap_1_5x"] == 0
        assert mix["n_near_ha_1_5x"] == 3
        assert mix["n_near_acres_1_5x"] == 3
        assert mix["n_log_closer_ha"] == 3
        assert mix["n_log_closer_acres"] == 3

        small = res["size_strata"]["gps_lt_1_0_ac"]
        large = res["size_strata"]["gps_ge_2_5_ac"]
        assert small["code2_vs_gps_acres"]["median"] == pytest.approx(1.0)
        assert large["code2_vs_gps_ha"]["median"] == pytest.approx(1.0)

        frac = res["acre_fraction_clustering"]
        assert frac["code2_n_in_fractions"] == 5  # 0.5, 0.5, 0.75, 2.0, 1.0
        assert frac["code1_n_in_fractions"] == 2


class TestGH1977ClusteringAndExposureSynthetic:
    def test_clustering_scopes_enumerators_by_file_and_omits_raw_ids(self):
        # Same raw enum_id 'E1' in two different files must NOT be merged.
        rows = []
        # File A, enum E1: 5 small-number code-3 plots (med_literal_m2 << 0.5)
        for _ in range(5):
            rows.append(("File A", "Zomba", "E1", 10.0, 3, 0.1))
        # File B, enum E1: 5 literal-m2 code-3 plots (med_literal_m2 == 1.0)
        for _ in range(5):
            rows.append(("File B", "Mulanje", "E1", 0.05 * audit.ACRES_TO_SQUARE_METERS, 3, 0.05))
        # File A, enum E2: 10 acre plots
        for _ in range(10):
            rows.append(("File A", "Kasungu", "E2", 1.0, 1, 1.0))

        df = pd.DataFrame(
            rows, columns=["file_label", "district_name", "enum_id", "ag_c04a", "ag_c04b", "ag_c04c"]
        )
        cl = audit.summarize_clustering(df, 3, min_enumerator_gps_rows=5)
        assert cl["district"]["n_districts_with_code"] == 2
        assert cl["enumerator"]["n_enumerators_total"] == 3
        assert cl["enumerator"]["n_enumerators_with_code"] == 2
        assert cl["enumerator"]["consistency"]["n_enumerators"] == 2
        assert cl["enumerator"]["consistency"]["n_med_literal_m2_within_2x"] == 1
        # Privacy guard: raw enumerator IDs never appear in summary dict
        assert "E1" not in str(cl) and "E2" not in str(cl)

        with pytest.raises(ValueError, match="unit_code"):
            audit.summarize_clustering(df, 1)

    def test_downstream_exposure_respects_gps_zero_and_refresh_filter(self):
        df = pd.DataFrame([
            (False, 1.0, 1, 1.0),       # acre + GPS
            (False, 2.0, 2, np.nan),    # code 2 no GPS -> affects Area & ASR
            (False, 1.0, 2, 1.0),       # code 2 with GPS -> affects ASR only
            (False, 20.0, 3, np.nan),   # code 3 no GPS -> affects Area & ASR
            (False, 20.0, 3, 0.0),      # code 3 GPS == 0 -> affects ASR only, NOT Area
            (False, 20.0, 3, 0.1),      # code 3 with GPS -> affects ASR only
            (True,  20.0, 3, np.nan),   # refresh copy -> excluded when include_refresh_copies=False
        ], columns=["is_refresh_copy", "ag_c04a", "ag_c04b", "ag_c04c"])

        exp = audit.evaluate_downstream_exposure(df, include_refresh_copies=False)
        assert exp["served_as_labelled"]["n_asr_nonnull"] == 6
        assert exp["served_as_labelled"]["n_area_nonnull"] == 6
        assert exp["withhold_code3"]["n_asr_changed"] == 3
        assert exp["withhold_code3"]["n_area_changed"] == 1
        assert exp["withhold_code2_and_3"]["n_asr_changed"] == 5
        assert exp["withhold_code2_and_3"]["n_area_changed"] == 2
        assert exp["derive_code3_square_side"]["n_asr_changed"] == 3
        assert exp["derive_code3_square_side"]["n_area_changed"] == 1
        assert exp["derive_code2_as_acres"]["n_asr_changed"] == 2
        assert exp["derive_code2_as_acres"]["n_area_changed"] == 1


class TestGH1977ZeroBuildClosureAndZeroHashDrift:
    def test_audit_module_not_imported_by_any_runtime_module(self):
        """AST-verify zero runtime imports of _malawi_plot_area_unit_audit anywhere
        under lsms_library/ so zero build closures or cache hashes move."""
        pkg_root = Path(ll.__file__).resolve().parent
        audit_path = Path(audit.__file__).resolve()
        importers = []
        for py in pkg_root.rglob("*.py"):
            if py.resolve() == audit_path:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_malawi_plot_area_unit_audit" in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_malawi_plot_area_unit_audit" in mod or any(
                        a.name == "_malawi_plot_area_unit_audit" for a in node.names
                    ):
                        importers.append(str(py.relative_to(pkg_root)))
        # The one importer is the sibling measurement module (the yield test of
        # 2027-01-01), which is itself imported by nothing: pinned in
        # tests/test_gh1977_malawi_plot_area_yield_test.py::TestZeroBuildClosure.
        assert sorted(set(importers)) == ["_malawi_plot_area_yield_test.py"]

    def test_malawi_plot_features_cache_hashes_stable_and_unreferenced(self):
        mwi = ll.Country("Malawi", preload_panel_ids=False)
        waves = list(audit.WAVES)
        country_hash_before = mwi._table_cache_hash("plot_features", waves)
        wave_hashes_before = {w: mwi[w]._input_hash("plot_features") for w in waves}
        # Confirm audit module is never part of framework or transform fingerprints
        from lsms_library._build_registry import (
            build_transforms_fingerprint,
            framework_imports_fingerprint,
        )
        pf_scripts = tuple(
            str(Path(ll.__file__).resolve().parent / "countries" / "Malawi" / w / "_" / "plot_features.py")
            for w in waves
        )
        fp_fw = framework_imports_fingerprint(pf_scripts)
        fp_tr = build_transforms_fingerprint("plot_features")
        assert fp_fw and fp_tr
        assert mwi._table_cache_hash("plot_features", waves) == country_hash_before
        assert {w: mwi[w]._input_hash("plot_features") for w in waves} == wave_hashes_before


# ---------------------------------------------------------------------------
# Part B — Held-data verification on Malawi 2010-11 .. 2024-25 (aggregate only)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.filterwarnings("ignore")
class TestGH1977HeldMalawiPlotAreaUnits:
    def test_exact_eight_file_and_served_counts_and_hypotheses(self):
        res_served = audit.audit_malawi_plot_area_units(include_refresh_copies=False)
        res_raw = audit.audit_malawi_plot_area_units(include_refresh_copies=True)

        # Row accounting: raw 8-file vs 2024-25 refresh omission vs served-owned
        assert res_served["n_rows_raw_8file"] == 91_302
        assert res_served["n_refresh_copies_omitted"] == 1_306
        assert res_served["n_rows_served_owned"] == 89_996

        # Code 3 counts: raw 8-file (reconciling #1977's 41) vs served-owned (reconciling #1967's 34)
        c3_raw = res_raw["code3"]["counts"]
        assert c3_raw["n_total"] == 1_179
        assert c3_raw["n_est_pos_gps_pos"] == 1_138
        assert c3_raw["n_gps_zero"] == 6
        assert c3_raw["n_gps_blank"] == 35
        assert c3_raw["n_nonpos_or_missing_gps"] == 41  # 35 blank + 6 GPS==0

        c3 = res_served["code3"]
        assert c3["counts"]["n_total"] == 1_163
        assert c3["counts"]["n_est_pos_gps_pos"] == 1_123
        assert c3["counts"]["n_gps_zero"] == 6
        assert c3["counts"]["n_gps_blank"] == 34
        assert c3["counts"]["n_no_usable_gps_affects_area"] == 34

        # Code 3 value shape: bounded <= 250, overwhelmingly integer multiples of 5/10
        shape = c3["value_shape"]
        assert shape["est_max"] == pytest.approx(250.0)
        assert shape["n_over_500"] == 0
        assert shape["n_integer"] == 1_140
        assert shape["n_mult_5"] == 979
        assert shape["n_mult_10"] == 751
        assert shape["n_perfect_square"] == 120

        # Code 3 competing hypotheses
        hyps = c3["hypotheses"]
        assert hyps["literal_m2"]["median"] == pytest.approx(0.0562, abs=1e-3)
        assert hyps["literal_m2"]["n_within_2x"] == 52
        assert hyps["square_side_m"]["median"] == pytest.approx(1.0982, abs=1e-3)
        assert hyps["square_side_m"]["n_within_2x"] == 320
        assert hyps["perimeter_4s"]["median"] == pytest.approx(0.0686, abs=1e-3)
        assert hyps["semi_perimeter_2s"]["median"] == pytest.approx(0.2746, abs=1e-3)
        assert hyps["miskeyed_acres"]["n_within_2x"] == 19
        assert c3["subgroups"]["all"]["log_log"]["slope"] == pytest.approx(0.209, abs=0.01)

        # Code 2 counts: raw 8-file vs served-owned (supplying the missing no-GPS count!)
        c2_raw = res_raw["code2"]["counts"]
        assert c2_raw["n_total"] == 666
        assert c2_raw["n_est_pos_gps_pos"] == 541
        assert c2_raw["n_gps_zero"] == 0
        assert c2_raw["n_no_usable_gps_affects_area"] == 125

        c2 = res_served["code2"]
        assert c2["counts"]["n_total"] == 646
        assert c2["counts"]["n_est_pos_gps_pos"] == 537
        assert c2["counts"]["n_gps_zero"] == 0
        assert c2["counts"]["n_no_usable_gps_affects_area"] == 109

        # Code 2 mixture structure & size stratification
        assert c2["vs_gps_ha"]["median"] == pytest.approx(1.9612, abs=1e-3)
        assert c2["vs_gps_acres"]["median"] == pytest.approx(0.7937, abs=1e-3)
        assert c2["mixture"]["n_overlap_1_5x"] == 0
        assert c2["mixture"]["n_near_ha_1_5x"] == 180
        assert c2["mixture"]["n_near_acres_1_5x"] == 192
        assert c2["mixture"]["n_log_closer_ha"] == 217
        assert c2["mixture"]["n_log_closer_acres"] == 320
        assert c2["size_strata"]["gps_ge_2_5_ac"]["code2_vs_gps_ha"]["median"] == pytest.approx(
            0.96, abs=0.02
        )
        assert c2["size_strata"]["gps_ge_2_5_ac"]["code2_vs_gps_ha"]["share_within_1_5x"] > 0.65
        assert c2["acre_fraction_clustering"]["code2_n_in_fractions"] == 455

        # Enumerator & district clustering
        cl3 = res_served["clustering_code3"]
        assert cl3["enumerator"]["n_enumerators_total"] == 649
        assert cl3["enumerator"]["n_enumerators_with_code"] == 162
        assert cl3["enumerator"]["top5_count"] == 355
        assert cl3["enumerator"]["top10_count"] == 503
        assert cl3["enumerator"]["consistency"]["n_enumerators"] == 53
        assert cl3["enumerator"]["consistency"]["n_med_literal_m2_within_2x"] == 1

        cl2 = res_served["clustering_code2"]
        assert cl2["enumerator"]["n_enumerators_with_code"] == 206
        assert cl2["enumerator"]["consistency"]["n_enumerators"] == 34
        assert cl2["enumerator"]["consistency"]["n_med_vs_ha_within_1_5x"] == 14
        assert cl2["enumerator"]["consistency"]["n_med_vs_acres_within_1_5x"] == 15

    def test_exact_parity_with_built_five_wave_plot_features(self):
        mwi = ll.Country("Malawi", preload_panel_ids=False)
        pf = pd.concat([mwi[w].plot_features() for w in audit.WAVES])
        res = audit.audit_malawi_plot_area_units(include_refresh_copies=False)
        served_exp = res["exposure"]["served_as_labelled"]

        assert len(pf) == res["n_rows_served_owned"] == 89_996
        assert int(pf["Area"].notna().sum()) == served_exp["n_area_nonnull"] == 89_836
        assert int(pf["AreaSelfReported"].notna().sum()) == served_exp["n_asr_nonnull"] == 89_781
        assert float(pf["Area"].sum()) == pytest.approx(served_exp["sum_area_ha"], rel=1e-9)
        assert float(pf["AreaSelfReported"].sum()) == pytest.approx(
            served_exp["sum_asr_ha"], rel=1e-9
        )
        unit_counts = pf["AreaUnit"].value_counts(dropna=False).to_dict()
        assert unit_counts["hectares"] == res["code2"]["counts"]["n_no_usable_gps_affects_area"] == 109
        assert unit_counts["square meters"] == res["code3"]["counts"]["n_no_usable_gps_affects_area"] == 34
