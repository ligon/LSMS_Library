"""GH #1531: Pre-ruling GPS plot-area scale, export-field (s16aq47 vs s16aq47a),
and farm_size / yield_kg policy audit in Guinea-Bissau, Benin, and Togo.

Two tiers:
1. Offline synthetic unit tests (``-m "not requires_s3"``):
   - Guinea-Bissau ``s16aq47`` vs ``s16aq47a / 10000`` reconciliation and
     farmer-unit breakdown.
   - ``log10(GPS / farmer_ha)`` bimodal (``0`` vs ``+4``) mode detection,
     unmeasured ``flag == 2`` pre-fill detection, anonymized cluster purity,
     and latitude-locked geographic-band artifact check.
   - Baseline vs Policy 1 vs Policy 2 ``MeasuredArea``, ``Area``, ``farm_size``,
     Site Q, and ``#1460`` ``yield_kg`` counterfactual accounting.
   - Zero runtime-import AST scan, ``_BUILD_TRANSFORMS`` closure check, and
     deterministic 64-hex ``Country._table_cache_hash`` / ``Wave._input_hash``
     stability check (zero cache hashes moved, no hardcoded digests).
2. Held-data verification tests (``@pytest.mark.requires_s3``):
   - Aggregate-only verification across all six EHCVM waves of
     ``Guinea-Bissau``, ``Benin``, and ``Togo`` (loaded once via
     ``@lru_cache``; zero real household, cluster, or enumerator IDs).
"""
from __future__ import annotations

import ast
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _ehcvm_gps_area_nonisa_audit as audit


HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Part A — Offline synthetic unit tests (no microdata)
# ---------------------------------------------------------------------------

class TestGH1531GnbQ47VsQ47aSynthetic:
    def test_reconciles_q47_vs_q47a_and_farmer_units(self):
        raw = pd.DataFrame(
            [
                # Dual: q47 == 0, q47a > 0 (GNB dominant dual pattern)
                (2, 1, 1, 1, 0.0, 400.0, 400.0, 2),
                # Dual: q47 == q47a (m^2 copied into both)
                (2, 1, 1, 2, 500.0, 500.0, 500.0, 2),
                # Dual: q47 == q47a / 10000 (exact ha vs m^2)
                (2, 1, 1, 3, 0.25, 2500.0, 0.30, 1),
                # Dual: q47 in 20k-30k band alongside small q47a
                (2, 1, 1, 4, 26000.0, 350.0, 1.5, 1),
                # Dual: q47 in 50k-70k band alongside small q47a
                (2, 1, 1, 5, 58000.0, 450.0, 2.0, 1),
                # Dual: q47 > 0, q47a == 0
                (2, 1, 1, 6, 300.0, 0.0, 300.0, 2),
                # q47_only vague 1: m^2 scale (10,000x est_ha)
                (1, 1, 2, 1, 2000.0, np.nan, 0.2, 1),
                # q47_only vague 2: ha scale (~1x est_ha)
                (2, 1, 2, 2, 1.2, np.nan, 1.0, 1),
                # q47_only vague 2: exact match to farmer m^2
                (2, 1, 2, 3, 300.0, np.nan, 300.0, 2),
                # Neither: flag == 2
                (1, 2, 3, 1, np.nan, np.nan, 1.0, 1),
                # Neither: missing flag
                (2, np.nan, 3, 2, np.nan, np.nan, 500.0, 2),
            ],
            columns=[
                "vague",
                "s16aq45",
                "s16aq02",
                "s16aq03",
                "s16aq47",
                "s16aq47a",
                "s16aq09a",
                "s16aq09b",
            ],
        )
        before = raw.copy(deep=True)
        res = audit.audit_gnb_q47_vs_q47a(raw)
        pd.testing.assert_frame_equal(raw, before)

        part = res["partition"]
        assert part["n_total"] == 11
        assert part["n_dual_q47_q47a"] == 6
        assert part["n_q47_only"] == 3
        assert part["n_q47a_only"] == 0
        assert part["n_neither"] == 2
        assert part["n_flag_1"] == 9
        assert part["n_flag_2"] == 1
        assert part["n_flag_missing"] == 1
        assert part["n_dual_vague_2"] == 6
        assert part["n_dual_farmer_unit_1"] == 3
        assert part["n_dual_farmer_unit_2"] == 3

        rec = res["dual_reconciliation"]
        assert rec["n_q47_zero_q47a_pos"] == 1
        assert rec["n_q47_pos_q47a_zero"] == 1
        assert rec["n_both_zero"] == 0
        assert rec["n_both_pos"] == 4
        assert rec["n_exact_q47_eq_q47a"] == 1
        assert rec["n_exact_q47_eq_q47a_div_10000"] == 1
        assert rec["q47_magnitude_bands"]["q47_1000_to_35000"] == 1
        assert rec["q47_magnitude_bands"]["q47_50000_to_70000"] == 1

        # q47_only split by vague
        assert res["q47_only_vague_1"]["n_pos"] == 1
        assert res["q47_only_vague_1"]["log10_ratio_bins"]["m2_band_3_to_5"] == 1
        assert res["q47_only_vague_2"]["n_pos"] == 2
        assert res["q47_only_vague_2"]["log10_ratio_bins"]["ha_band_neg1_to_1"] == 1
        assert res["q47_only_vague_2"]["by_farmer_unit"]["square_meters"]["n_exact_eq_est_raw"] == 1

    def test_missing_columns_raise(self):
        with pytest.raises(ValueError, match="missing required columns"):
            audit.audit_gnb_q47_vs_q47a(pd.DataFrame({"s16aq47": [1.0]}))


class TestGH1531WaveScaleAndModesSynthetic:
    SYNTHETIC_GRAPPES = (99999101, 99999202, 99999303, 99999401, 99999402)

    def test_detects_bimodal_ha_vs_m2_clusters_prefill_and_geo_bands(self):
        rows = []
        # Cluster 99999101 (pure ha, vague 1): 6 plots ~ 1x farmer ha
        for p in range(1, 7):
            rows.append((1, 99999101, p, 1, 1, 1.0, 1.0, 1.0, 1, "North", 11.2, -15.8))
        # Cluster 99999202 (pure m^2, vague 2): 6 plots ~ 10,000x farmer ha (2k..12k m^2)
        for p in range(1, 7):
            rows.append((2, 99999202, p, 1, 1, 1.0, 10_000.0 * p / 5.0, p / 5.0, 1, "South", 12.1, -14.5))
        # Cluster 99999303 (mixed, vague 1): 3 ha + 3 m^2
        for p in range(1, 4):
            rows.append((1, 99999303, p, 1, 1, 1.0, 0.8, 1.0, 1, "South", 11.8, -15.1))
        for p in range(4, 7):
            rows.append((1, 99999303, p, 1, 1, 1.0, 5_000.0, 0.5, 1, "South", 11.8, -15.1))
        # Unmeasured flag == 2 pre-filled with est_ha (Togo 2021-22 pattern)
        rows.append((2, 99999101, 9, 1, 1, 2.0, 2.0, 2.0, 1, "North", 11.2, -15.8))
        # Placeholder row (missing s16aq02/s16aq03)
        rows.append((1, 99999101, 10, np.nan, np.nan, np.nan, np.nan, np.nan, np.nan, "North", 11.2, -15.8))
        # Geographic-band latitude-locked cluster in [20k, 30k]
        for grp_id, lat_val, val_base in [(99999401, 11.2, 25000.0), (99999402, 12.4, 27600.0)]:
            for p in range(1, 4):
                rows.append((2, grp_id, p, 1, 1, 1.0, val_base + 50.0 * p, 1.0, 1, "West", lat_val, -16.0))

        df = pd.DataFrame(
            rows,
            columns=[
                "vague",
                "grappe",
                "menage",
                "s16aq02",
                "s16aq03",
                "s16aq45",
                "s16aq47",
                "s16aq09a",
                "s16aq09b",
                "region",
                "lat",
                "lon",
            ],
        )
        res = audit.audit_wave_gps_scale(
            df,
            region_series=df["region"],
            lat_series=df["lat"],
            lon_series=df["lon"],
            country="Synthetic",
            wave="2018",
        )

        assert res["counts"]["n_source_rows"] == 26
        assert res["counts"]["n_valid_plots"] == 25
        assert res["counts"]["n_placeholder_rows"] == 1
        assert res["counts"]["n_meas_pos"] == 24
        assert res["counts"]["n_flag2_q47_nonnull"] == 1
        assert res["counts"]["n_flag2_q47_matches_est_ha"] == 1

        bins = res["log10_ratio_bins"]
        assert bins["ha_band_neg1_to_1"] == 9
        assert bins["m2_band_3_to_5"] == 15

        purity = res["cluster_purity"]
        assert purity["n_clusters_ge5"] == 3
        assert purity["n_pure_ha_lt10pct_m2"] == 1
        assert purity["n_mixed_10_to_90pct_m2"] == 1
        assert purity["n_pure_m2_gt90pct_m2"] == 1

        geo = res["geographic_bands"]["band_20k_to_30k"]
        assert geo["n"] == 6
        assert geo["within_cluster_median_cv"] < 0.01
        assert geo["corr_latitude"] > 0.95

        # Privacy check: raw cluster/household identifiers never appear in serialized summary
        dumped = str(res)
        for token in ("99999101", "99999202", "99999303", "99999401", "99999402"):
            assert token not in dumped


class TestGH1531PolicyCounterfactualsSynthetic:
    def test_policies_and_downstream_farm_size_site_q_yield_accounting(self):
        # 5 synthetic plots across 3 households in one wave
        src = pd.DataFrame(
            [
                # p1: clean ha GPS (1.0 ha), est 1.0 ha
                ("hh1", "2018", "1_1", 1, 1.0, np.nan, 1.0, 1),
                # p2: m^2-contaminated GPS > 1000 (15,000 -> 1.5 ha), est 1.5 ha
                ("hh1", "2018", "1_2", 1, 15_000.0, np.nan, 1.5, 1),
                # p3: m^2-contaminated GPS in (100, 500] (400 -> 0.04 ha), est 400 m^2 = 0.04 ha
                ("hh2", "2018", "1_1", 1, 400.0, np.nan, 400.0, 2),
                # p4: uncorroborated extreme GPS (700 ha) with est 2.0 ha (lr = 2.54, outside [3, 5])
                ("hh2", "2018", "1_2", 1, 700.0, np.nan, 2.0, 1),
                # p5: dual q47 == 0, explicit q47a = 5,000 m^2 (0.5 ha), est 0.5 ha
                ("hh3", "2018", "1_1", 1, 0.0, 5_000.0, 0.5, 1),
            ],
            columns=["i", "t", "plot_id", "s16aq45", "s16aq47", "s16aq47a", "s16aq09a", "s16aq09b"],
        )
        idx = pd.MultiIndex.from_frame(src[["i", "t", "plot_id"]])
        src_idx = src.set_index(idx)
        pols = audit.apply_gps_area_policies(src_idx, has_q47a=True)

        # Baseline: p1=1.0, p2=NA (>1000 clamped without fallback!), p3=400.0, p4=700.0, p5=NA (0 clamped!)
        base = pols["baseline"]
        assert base.loc[("hh1", "2018", "1_1"), "Area"] == pytest.approx(1.0)
        assert pd.isna(base.loc[("hh1", "2018", "1_2"), "Area"])
        assert base.loc[("hh2", "2018", "1_1"), "Area"] == pytest.approx(400.0)
        assert base.loc[("hh2", "2018", "1_2"), "Area"] == pytest.approx(700.0)
        assert pd.isna(base.loc[("hh3", "2018", "1_1"), "Area"])

        # Policy 1: p1=1.0 (kept), p2=1.5 (m2_corroborated), p3=0.04 (m2_corroborated),
        #           p4=withheld -> fallback 2.0, p5=0.5 (q47a_m2_to_ha)
        p1 = pols["policy_1"]
        assert p1.loc[("hh1", "2018", "1_1"), "MeasuredArea"] == pytest.approx(1.0)
        assert p1.loc[("hh1", "2018", "1_2"), "MeasuredArea"] == pytest.approx(1.5)
        assert p1.loc[("hh2", "2018", "1_1"), "MeasuredArea"] == pytest.approx(0.04)
        assert pd.isna(p1.loc[("hh2", "2018", "1_2"), "MeasuredArea"])
        assert p1.loc[("hh2", "2018", "1_2"), "Area"] == pytest.approx(2.0)
        assert p1.loc[("hh3", "2018", "1_1"), "MeasuredArea"] == pytest.approx(0.5)

        # Policy 2: p1=1.0 kept; p2/p3/p4/p5 all withheld -> Area falls back to farmer est_ha!
        p2 = pols["policy_2"]
        assert int(p2["MeasuredArea"].notna().sum()) == 1
        assert p2.loc[("hh1", "2018", "1_2"), "Area"] == pytest.approx(1.5)
        assert p2.loc[("hh2", "2018", "1_1"), "Area"] == pytest.approx(0.04)
        assert p2.loc[("hh2", "2018", "1_2"), "Area"] == pytest.approx(2.0)
        assert p2.loc[("hh3", "2018", "1_1"), "Area"] == pytest.approx(0.5)

        # Build synthetic pf_base & cp frames to verify summarize_policy_impacts
        pf_idx = pd.MultiIndex.from_arrays(
            [src["i"], src["t"], ["v1"] * len(src), src["plot_id"]],
            names=["i", "t", "v", "plot_id"],
        )
        pf_base = pd.DataFrame({"Area": base["Area"].to_numpy()}, index=pf_idx)
        pf_base.attrs["country"] = "Togo"

        cp_idx = pd.MultiIndex.from_arrays(
            [src["i"], src["t"], src["plot_id"], ["Maize"] * len(src), ["Kg"] * len(src), ["shelled"] * len(src)],
            names=["i", "t", "plot_id", "j", "u", "condition"],
        )
        cp = pd.DataFrame({"Quantity": [1000.0, 1500.0, 40.0, 2000.0, 500.0]}, index=cp_idx)
        cp.attrs["country"] = "Togo"

        summary = audit.summarize_policy_impacts(pf_base, cp, pols, country="Togo")
        assert summary["baseline_parity"]["na_pattern_exact"] is True
        assert summary["baseline_parity"]["max_abs_diff"] == pytest.approx(0.0)
        # Togo is in _YIELD_LAND_ROUTE_HELD -> default on='parcel' returns 0 rows
        assert summary["default_yield_kg_on_parcel_held"]["rows_returned"] == 0

        # Baseline yield_kg(on='plot'): only p1 (1000), p3 (40/400=0.1), p4 (2000/700=2.86) join -> 2 rows < 10 kg/ha
        b_y = summary["policies"]["baseline"]["2018"]["yield_kg_literal"]
        assert b_y["n"] == 3
        assert b_y["n_lt_10"] == 2

        # Policy 1 & Policy 2: all 5 plots join at exact 1,000 kg/ha, 0 rows < 10 kg/ha!
        for pname in ("policy_1", "policy_2"):
            py = summary["policies"][pname]["2018"]["yield_kg_literal"]
            assert py["n"] == 5
            assert py["median"] == pytest.approx(1000.0)
            assert py["n_lt_10"] == 0


class TestGH1531ZeroBuildClosureAndZeroHashDrift:
    def test_audit_module_not_imported_by_any_runtime_module(self):
        """AST-verify zero runtime imports of _ehcvm_gps_area_nonisa_audit anywhere under lsms_library/."""
        pkg_root = Path(ll.__file__).resolve().parent
        audit_path = Path(audit.__file__).resolve()
        importers: list[str] = []
        for py in pkg_root.rglob("*.py"):
            if py.resolve() == audit_path:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_ehcvm_gps_area_nonisa_audit" in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_ehcvm_gps_area_nonisa_audit" in mod or any(
                        a.name == "_ehcvm_gps_area_nonisa_audit" for a in node.names
                    ):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == []

    def test_zero_build_transforms_closure_coupling(self):
        """Verify zero _BUILD_TRANSFORMS closures reference _ehcvm_gps_area_nonisa_audit."""
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, name
            assert not any(
                "_ehcvm_gps_area_nonisa_audit" in str(p) for p in parts
            ), f"{name} closure unexpectedly references _ehcvm_gps_area_nonisa_audit"

    def test_country_and_wave_cache_hashes_deterministic_64hex_and_unmoved(self):
        """Verify 64-hex deterministic cache hashes across all three countries (no hardcoded digests)."""
        country_waves = {
            "Guinea-Bissau": ["2018-19"],
            "Benin": ["2018-19", "2021-22"],
            "Togo": ["2018", "2021-22"],
        }
        pkg_root = Path(ll.__file__).resolve().parent
        for cname, waves in country_waves.items():
            c = ll.Country(cname, preload_panel_ids=False)
            ch_1 = c._table_cache_hash("plot_features", waves)
            wh_1 = {w: c[w]._input_hash("plot_features") for w in waves}

            assert HEX64_RE.match(ch_1), f"{cname} country hash not 64-hex: {ch_1!r}"
            for w, wh in wh_1.items():
                assert HEX64_RE.match(wh), f"{cname}/{w} wave hash not 64-hex: {wh!r}"

            pf_scripts = tuple(
                str(pkg_root / "countries" / cname / w / "_" / "plot_features.py")
                for w in waves
            )
            fp_fw = _build_registry.framework_imports_fingerprint(pf_scripts)
            fp_tr = _build_registry.build_transforms_fingerprint("plot_features")
            assert fp_fw and fp_tr

            # Re-evaluating after audit import/fingerprint inspection produces identical hashes
            assert c._table_cache_hash("plot_features", waves) == ch_1
            assert {w: c[w]._input_hash("plot_features") for w in waves} == wh_1


# ---------------------------------------------------------------------------
# Part B — Held-data verification across all 3 countries / 6 waves
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.filterwarnings("ignore")
class TestGH1531HeldNonIsaGpsAudit:
    def test_guinea_bissau_2018_19_partition_q47_vs_q47a_and_geo_artifact(self):
        full = audit.run_full_nonisa_gps_audit()
        gnb = full["Guinea-Bissau"]
        q = gnb["gnb_2018_19_q47_vs_q47a"]

        # Pin exact GH #1531 source-presence partition (9,873 = 1,191 + 3,612 + 5,070)
        part = q["partition"]
        assert part["n_total"] == 9_873
        assert part["n_dual_q47_q47a"] == 1_191
        assert part["n_q47_only"] == 3_612
        assert part["n_q47a_only"] == 0
        assert part["n_neither"] == 5_070
        assert part["n_dual_vague_2"] == 1_191
        assert part["n_dual_flag_1"] == 1_191
        assert part["n_dual_farmer_unit_1"] == 442
        assert part["n_dual_farmer_unit_2"] == 749

        # Pin exact dual-present reconciliation: q47 is NOT q47a / 10000!
        rec = q["dual_reconciliation"]
        assert rec["n_q47_zero_q47a_pos"] == 653
        assert rec["n_q47_pos_q47a_zero"] == 4
        assert rec["n_both_zero"] == 0
        assert rec["n_both_pos"] == 534
        assert rec["n_exact_q47_eq_q47a"] == 33
        assert rec["n_exact_q47_eq_q47a_div_10000"] == 0
        assert rec["ratio_q47_over_q47a_quantiles"]["median"] == pytest.approx(73.76, abs=0.1)
        assert rec["q47_magnitude_bands"]["q47_1000_to_35000"] == 232
        assert rec["q47_magnitude_bands"]["q47_50000_to_70000"] == 231

        # Pin q47_only vague 1 vs vague 2 distributions
        assert q["q47_only_vague_1"]["n_total"] == 659
        assert q["q47_only_vague_1"]["n_zero"] == 38
        assert q["q47_only_vague_1"]["n_pos"] == 621
        assert q["q47_only_vague_1"]["log10_ratio_bins"]["m2_band_3_to_5"] == 448
        assert q["q47_only_vague_2"]["n_total"] == 2_953
        assert q["q47_only_vague_2"]["n_zero"] == 85
        assert q["q47_only_vague_2"]["n_pos"] == 2_868
        assert q["q47_only_vague_2"]["log10_ratio_bins"]["m2_band_3_to_5"] == 2_158

        # Pin latitude-locked coordinate artifact in [20k, 30k] & [50k, 70k] vs control (100, 1000]
        geo18 = gnb["wave_audits"]["2018-19"]["geographic_bands"]
        assert geo18["band_20k_to_30k"]["n"] == 662
        assert geo18["band_20k_to_30k"]["within_cluster_median_cv"] < 0.02
        assert geo18["band_20k_to_30k"]["corr_latitude"] > 0.70
        assert geo18["band_50k_to_70k"]["n"] == 302
        assert geo18["band_50k_to_70k"]["within_cluster_median_cv"] < 0.02
        assert geo18["band_50k_to_70k"]["corr_latitude"] > 0.75
        assert geo18["band_100_to_1000_control"]["within_cluster_median_cv"] > 0.40
        assert abs(geo18["band_100_to_1000_control"]["corr_latitude"]) < 0.05

        # Pin Guinea-Bissau 2021-22 (unwired) extreme GPS contamination & recurring geo bands
        w21 = gnb["wave_audits"]["2021-22"]
        assert w21["has_q47a"] is False
        assert w21["counts"]["n_source_rows"] == 10_807
        assert w21["counts"]["n_valid_plots"] == 9_032
        assert w21["counts"]["n_meas_pos"] == 6_224
        assert w21["magnitude_counts"]["gt_100"] == 5_990
        assert w21["magnitude_counts"]["gt_500"] == 3_257
        assert w21["magnitude_counts"]["gt_1000"] == 1_395
        assert w21["log10_ratio_bins"]["m2_band_3_to_5"] == 3_666
        assert w21["geographic_bands"]["band_20k_to_30k"]["n"] == 118
        assert w21["geographic_bands"]["band_20k_to_30k"]["within_cluster_median_cv"] < 0.02
        assert w21["geographic_bands"]["band_50k_to_70k"]["n"] == 188
        assert w21["geographic_bands"]["band_50k_to_70k"]["within_cluster_median_cv"] < 0.05

    def test_benin_and_togo_extreme_hectares_and_bimodal_ratios(self):
        full = audit.run_full_nonisa_gps_audit()

        # Benin 2018-19
        b18 = full["Benin"]["wave_audits"]["2018-19"]
        assert b18["has_q47a"] is False
        assert b18["counts"]["n_valid_plots"] == 7_588
        assert b18["counts"]["n_meas_pos"] == 7_018
        assert b18["magnitude_counts"]["gt_100"] == 1_924
        assert b18["magnitude_counts"]["gt_500"] == 1_390
        assert b18["magnitude_counts"]["gt_1000"] == 1_256
        assert b18["log10_ratio_bins"]["ha_band_neg1_to_1"] == 4_881
        assert b18["log10_ratio_bins"]["m2_band_3_to_5"] == 1_424

        # Benin 2021-22
        b21 = full["Benin"]["wave_audits"]["2021-22"]
        assert b21["has_q47a"] is False
        assert b21["counts"]["n_valid_plots"] == 7_554
        assert b21["counts"]["n_meas_pos"] == 6_171
        assert b21["magnitude_counts"]["gt_100"] == 1_320
        assert b21["magnitude_counts"]["gt_500"] == 1_137
        assert b21["magnitude_counts"]["gt_1000"] == 994
        assert b21["log10_ratio_bins"]["ha_band_neg1_to_1"] == 4_610
        assert b21["log10_ratio_bins"]["m2_band_3_to_5"] == 1_034

        # Togo 2018
        t18 = full["Togo"]["wave_audits"]["2018"]
        assert t18["has_q47a"] is False
        assert t18["counts"]["n_valid_plots"] == 9_557
        assert t18["counts"]["n_meas_pos"] == 6_773
        assert t18["magnitude_counts"]["gt_100"] == 1_803
        assert t18["magnitude_counts"]["gt_500"] == 1_660
        assert t18["magnitude_counts"]["gt_1000"] == 1_528
        assert t18["log10_ratio_bins"]["ha_band_neg1_to_1"] == 4_415
        assert t18["log10_ratio_bins"]["m2_band_3_to_5"] == 1_753

        # Togo 2021-22: already clean in hectares, zero >100 ha, flag==2 pre-filled with est_ha
        t21 = full["Togo"]["wave_audits"]["2021-22"]
        assert t21["has_q47a"] is False
        assert t21["counts"]["n_valid_plots"] == 9_182
        assert t21["counts"]["n_meas_pos"] == 4_787
        assert t21["counts"]["n_flag2_q47_nonnull"] == 4_393
        assert t21["counts"]["n_flag2_q47_matches_est_ha"] == 4_392
        assert t21["magnitude_counts"]["gt_100"] == 0
        assert t21["magnitude_counts"]["gt_500"] == 0
        assert t21["magnitude_counts"]["gt_1000"] == 0
        assert t21["log10_ratio_bins"]["m2_band_3_to_5"] == 0
        assert t21["log10_ratio_bins"]["ha_band_neg1_to_1"] == 4_455

    def test_baseline_parity_yield_hold_and_policy_counterfactual_impacts(self):
        full = audit.run_full_nonisa_gps_audit()

        for cname in audit.COUNTRIES:
            imp = full[cname]["policy_impacts"]
            assert imp["has_served_measured_area"] is False
            assert imp["baseline_parity"]["na_pattern_exact"] is True
            assert imp["baseline_parity"]["max_abs_diff"] == pytest.approx(0.0, abs=1e-12)
            # All three countries are currently held off yield_kg(on='parcel')
            assert imp["default_yield_kg_on_parcel_held"]["rows_returned"] == 0
            assert imp["default_yield_kg_on_parcel_held"]["warnings_count"] >= 1

        # Guinea-Bissau 2018-19 counterfactuals
        gnb_p = full["Guinea-Bissau"]["policy_impacts"]["policies"]
        assert gnb_p["baseline"]["2018-19"]["area"]["mean"] == pytest.approx(137.85, abs=0.05)
        assert gnb_p["baseline"]["2018-19"]["site_q"]["high_flags"] == 0  # self-masked by p90=497 ha
        assert gnb_p["policy_2"]["2018-19"]["area"]["mean"] < 5.0
        assert gnb_p["policy_2"]["2018-19"]["farm_size"]["n"] == 3_515
        assert gnb_p["policy_2"]["2018-19"]["yield_kg_literal"]["n"] == 651
        assert gnb_p["policy_2"]["2018-19"]["yield_kg_literal"]["n_lt_10"] < (
            gnb_p["baseline"]["2018-19"]["yield_kg_literal"]["n_lt_10"]
        )

        # Benin 2018-19 & 2021-22 counterfactuals
        ben_p = full["Benin"]["policy_impacts"]["policies"]
        assert ben_p["baseline"]["2018-19"]["site_q"]["high_flags"] == 0  # self-masked by p90=113 ha
        assert ben_p["baseline"]["2021-22"]["site_q"]["high_flags"] == 145
        assert ben_p["policy_2"]["2018-19"]["area"]["mean"] < 3.0
        assert ben_p["policy_2"]["2021-22"]["area"]["mean"] < 2.0
        assert ben_p["policy_2"]["2018-19"]["site_q"]["high_flags"] == 0
        assert ben_p["policy_2"]["2021-22"]["site_q"]["high_flags"] <= 2
        assert ben_p["policy_2"]["2018-19"]["yield_kg_literal"]["n"] == 5_318
        assert ben_p["policy_2"]["2021-22"]["yield_kg_literal"]["n"] == 3_961

        # Togo 2018 & 2021-22 counterfactuals
        tgo_p = full["Togo"]["policy_impacts"]["policies"]
        assert tgo_p["baseline"]["2018"]["site_q"]["high_flags"] == 244
        assert tgo_p["policy_1"]["2018"]["site_q"]["high_flags"] == 33
        assert tgo_p["policy_2"]["2018"]["site_q"]["high_flags"] == 4
        assert tgo_p["policy_2"]["2018"]["area"]["mean"] < 1.0
        assert tgo_p["policy_2"]["2018"]["yield_kg_literal"]["n_lt_10"] == 0
        # Togo 2021-22 unchanged across all policies
        assert tgo_p["policy_1"]["2021-22"]["n_area_changed_vs_baseline"] == 0
        assert tgo_p["policy_2"]["2021-22"]["n_area_changed_vs_baseline"] == 0

        # Synthetic IDs never collide with real sample() household/cluster IDs
        syn_tokens = {str(x) for x in TestGH1531WaveScaleAndModesSynthetic.SYNTHETIC_GRAPPES} | {
            "hh1",
            "hh2",
            "hh3",
        }
        for cname in ("Guinea-Bissau", "Benin", "Togo"):
            smp = ll.Country(cname, preload_panel_ids=False).sample()
            real_ids = {str(x) for x in smp.index.get_level_values("i").unique()} | {
                str(x) for x in smp["v"].dropna().unique()
            }
            assert syn_tokens.isdisjoint(real_ids), f"Synthetic ID collision in {cname}"
