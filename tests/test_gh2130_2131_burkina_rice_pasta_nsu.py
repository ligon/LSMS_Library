"""Tests for Burkina Faso GH #2130 (imported-rice kg-in-sack) & GH #2131
(pasta medium-packet bimodal NSU cell & cross-unit valuation sensitivity).

Two tiers:
  1. Synthetic & static isolation tests (always run, offline):
     - ``screen_rice_kg_in_sack_2021``: count-equals-marking detection, Panel
       ``#2054`` exclusion vs Cross-Section retention, leave-own-household-out
       peer isolation, ordinary sack-count controls, and input non-mutation.
     - ``screen_nsu_multiscale_cells`` and ``pasta_cross_unit_valuation_sensitivity``:
       multi-scale dispersion (``scale_ratio >= 10`` and ``IQR/median >= 3``),
       size inversions (national and per-stratum ``medium > large``), and exact
       three-method valuation sensitivity.
     - Build-closure isolation proof: AST scan of ``lsms_library/``, check of
       ``build_transforms._BUILD_TRANSFORMS``, and deterministic 64-hex hash
       computation (zero hardcoded hash strings).
  2. Held-data L1 tests (``@pytest.mark.requires_s3``):
     - Pin every GH #2130 and GH #2131 figure, broader sized-unit screen,
       ``ehcvm_conso`` reconciliation, full Burkina NSU census, and served
       ``Paquet (Moyen)`` exposure directly against local L1 microdata.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _burkina_rice_pasta_nsu_audit as audit
from lsms_library._build_registry import _BUILD_TRANSFORMS


# ---------------------------------------------------------------------------
# Tier 1: Synthetic offline tests
# ---------------------------------------------------------------------------


def _synth_rice_row(
    component: str,
    menage: int,
    *,
    vague: int = 1,
    grappe: int = 10,
    product: int = 3,
    qty: float = 5.0,
    produced: float = 0.0,
    gift: float = 0.0,
    cons: tuple[int, int] = (100, 0),
    recency: int = 1,
    count: float = 1.0,
    last: tuple[int, int] = (100, 0),
    bill: float = 440.0,
) -> dict[str, object]:
    return {
        "component": component,
        "vague": vague,
        "grappe": grappe,
        "menage": menage,
        "s07bq01": product,
        "s07bq03a": qty,
        "s07bq03b": cons[0],
        "s07bq03c": cons[1],
        "s07bq04": produced,
        "s07bq05": gift,
        "s07bq06": recency,
        "s07bq07a": count,
        "s07bq07b": last[0],
        "s07bq07c": last[1],
        "s07bq08": bill,
        "valued_876": False,
    }


class TestRiceKgInSackSynthetic:
    def test_count_equals_marking_panel_2054_and_ordinary_controls(self):
        rows = [
            # Panel cluster (vague=1, grappe=10): 3 valid kg peers @ 400, 440, 460 -> median 440
            _synth_rice_row("Panel", 1, count=1.0, bill=400.0),
            _synth_rice_row("Panel", 2, count=2.0, bill=880.0),
            _synth_rice_row("Panel", 3, count=1.0, bill=460.0),
            # Panel #2054 sentinel bill (9,999): MUST be excluded from Panel peers
            _synth_rice_row("Panel", 4, count=1.0, bill=9999.0),
            # Flagged household's OWN kg purchase (same grappe & menage=5): MUST be excluded from its peers
            _synth_rice_row("Panel", 5, count=1.0, bill=5000.0),
            # Flagged 25 kg sack with count == 25 and bill 11,000 (440/kg as kg, 17.6/kg as sacks)
            _synth_rice_row("Panel", 5, last=(136, 0), count=25.0, bill=11_000.0),
            # Ordinary 25 kg sack control (count=1, bill=11,000 -> 440/kg as sack, 11,000/kg as kg)
            _synth_rice_row("Panel", 6, last=(136, 0), count=1.0, bill=11_000.0),
            # Ordinary 50 kg sack control (count=2, bill=44,000 -> 440/kg as sack)
            _synth_rice_row("Panel", 7, last=(138, 0), count=2.0, bill=44_000.0),
            # Non-recent (recency=4) and zero-remainder rows MUST be excluded from comparisons
            _synth_rice_row("Panel", 8, last=(136, 0), count=25.0, bill=11_000.0, recency=4),
            _synth_rice_row("Panel", 9, last=(136, 0), count=25.0, bill=11_000.0, qty=3.0, produced=3.0),
            # Cross-Section same (vague=1, grappe=10): MUST stay disjoint from Panel!
            # Only 2 Cross_Section kg peers @ 400 and 420 -> median 410 (and 9,999 is NOT excluded on CS!)
            _synth_rice_row("Cross_Section", 11, count=1.0, bill=400.0),
            _synth_rice_row("Cross_Section", 12, count=1.0, bill=420.0),
            _synth_rice_row("Cross_Section", 13, count=25.0, bill=9999.0),  # CS keeps 9,999 (~399.96/kg)
            _synth_rice_row("Cross_Section", 14, last=(138, 0), count=50.0, bill=20_000.0),
        ]
        df = pd.DataFrame(rows)
        before = df.copy(deep=True)

        res = audit.screen_rice_kg_in_sack_2021(df, exclude_panel_2054=True, min_peers=3)
        pd.testing.assert_frame_equal(df, before, check_exact=True)

        s = res.summary
        assert s["panel_2054_excluded"] == 1
        # Panel peers: menages 1, 2, 3, 5 (4 rows; menage 4 excluded by #2054); CS peers: 11, 12, 13 (3 rows)
        assert s["eligible_peer_transactions"] == 7
        assert s["eligible_peers_by_component"] == {"Cross_Section": 3, "Panel": 4}
        # Comparisons: Panel menages 5 (flagged 136), 6 (ord 136), 7 (ord 138) + CS menage 14 (flagged 138)
        assert s["eligible_comparisons"] == 4
        assert s["n_count_equals_sack_kg"] == 2
        assert s["flagged_by_component"] == {"Cross_Section": 1, "Panel": 1}
        assert s["flagged_all_ratio_as_sack_lt_0_10"] is True
        assert s["flagged_all_ratio_as_kg_in_0_80_1_25"] is True

        # Panel menage 5 has 3 peers (menages 1,2,3 -> median 440; own menage 5 excluded -> exact ratio 1.0 as kg).
        p5 = res.comparisons.loc[
            (res.comparisons["component"] == "Panel") & (res.comparisons["menage"] == 5)
        ].iloc[0]
        assert int(p5["peer_households"]) == 3
        assert float(p5["peer_kg_median"]) == pytest.approx(440.0)
        assert float(p5["ratio_as_sack"]) == pytest.approx(0.04)
        assert float(p5["ratio_as_kg"]) == pytest.approx(1.0)

        # CS menage 14 sees ONLY CS peers (menages 11, 12, 13 -> [400, 420, 399.96] -> median 400).
        cs14 = res.comparisons.loc[
            (res.comparisons["component"] == "Cross_Section") & (res.comparisons["menage"] == 14)
        ].iloc[0]
        assert int(cs14["peer_households"]) == 3
        assert float(cs14["peer_kg_median"]) == pytest.approx(400.0)
        assert float(cs14["ratio_as_sack"]) == pytest.approx(0.02)
        assert float(cs14["ratio_as_kg"]) == pytest.approx(1.0)

        # Ordinary sack controls (Panel menages 6 and 7): both within 2x as sacks, 0 within 2x as kg.
        assert s["other_with_min_peers"] == 2
        assert s["other_min_peers_within_2x_as_sack"] == 2
        assert s["other_min_peers_within_2x_as_kg"] == 0

    def test_invalid_parameters_raise(self):
        df = pd.DataFrame([_synth_rice_row("Panel", 1)])
        with pytest.raises(ValueError, match="min_peers"):
            audit.screen_rice_kg_in_sack_2021(df, min_peers=0)
        with pytest.raises(ValueError, match="sack_kg_map"):
            audit.screen_rice_kg_in_sack_2021(df, sack_kg_map={136: 1.0})
        with pytest.raises(KeyError, match="missing required columns"):
            audit.screen_rice_kg_in_sack_2021(df.drop(columns=["s07bq08"]))


class TestNsuMultiscaleAndPastaSynthetic:
    def test_nsu_multiscale_iqr_and_inversion_guards(self):
        # Product 20 unit 129:
        #   size 1: tight around 200 g
        #   size 2: bimodal [200, 200, 250, 8000] -> median 225, q25 200, q75 2187.5 -> IQR/med = 8.83, scale = 40
        #   size 3: 4500 g everywhere -> stratum 4 has medium (8000) > large (4500)
        # Product 21 unit 129:
        #   size 1: 300 g, size 2: 200 g -> nationally inverted, low dispersion
        rows = [
            (1, "Alpha Urbain", 20, 129, 1, 200.0),
            (2, "Alpha Rural", 20, 129, 1, 200.0),
            (3, "Beta Urbain", 20, 129, 1, 200.0),
            (4, "Beta Rural", 20, 129, 1, 200.0),
            (1, "Alpha Urbain", 20, 129, 2, 200.0),
            (2, "Alpha Rural", 20, 129, 2, 200.0),
            (3, "Beta Urbain", 20, 129, 2, 250.0),
            (4, "Beta Rural", 20, 129, 2, 8000.0),
            (1, "Alpha Urbain", 20, 129, 3, 4500.0),
            (2, "Alpha Rural", 20, 129, 3, 4500.0),
            (3, "Beta Urbain", 20, 129, 3, 4500.0),
            (4, "Beta Rural", 20, 129, 3, 4500.0),
            (1, "Alpha Urbain", 21, 129, 1, 300.0),
            (1, "Alpha Urbain", 21, 129, 2, 200.0),
        ]
        table = pd.DataFrame(rows, columns=["strate", "strate_label", "codpr", "uniteID", "tailleID", "poids_moyen"])
        before = table.copy(deep=True)

        out = audit.screen_nsu_multiscale_cells(table, min_scale_ratio=10.0, min_iqr_ratio=3.0)
        pd.testing.assert_frame_equal(table, before, check_exact=True)

        med = out.loc[(20, 129, 2)]
        assert med["median_g"] == pytest.approx(225.0)
        assert med["scale_ratio"] == pytest.approx(40.0)
        assert bool(med["several_scales"]) is True
        assert bool(med["high_iqr_dispersion"]) is True
        assert int(med["strata_medium_over_large"]) == 1
        assert bool(med["medium_gt_large_stratum"]) is True
        assert bool(med["flagged_multiscale_or_inversion"]) is True

        small = out.loc[(20, 129, 1)]
        assert bool(small["flagged_multiscale_or_inversion"]) is False
        assert bool(small["flagged_any_guard"]) is False

        inv = out.loc[(21, 129, 1)]
        assert bool(inv["national_size_inverted"]) is True
        assert bool(inv["flagged_any_guard"]) is True

        with pytest.raises(ValueError, match="min_iqr_ratio"):
            audit.screen_nsu_multiscale_cells(table, min_iqr_ratio=0.0)

    def test_pasta_valuation_sensitivity_exact_three_methods(self):
        nsu = pd.DataFrame([
            (1, "Alpha Urbain", 20, 129, 1, 200.0),
            (2, "Beta Rural", 20, 129, 1, 200.0),
            (1, "Alpha Urbain", 20, 129, 2, 1000.0),
            (2, "Beta Rural", 20, 129, 2, 200.0),
        ], columns=["strate", "strate_label", "codpr", "uniteID", "tailleID", "poids_moyen"])
        # National medians: small = 200, medium = 600 -> national ratio = 200/600 = 1/3.
        # Stratum Alpha Urbain: ratio = 200/1000 = 1/5; Beta Rural: ratio = 200/200 = 1.

        s07b = pd.DataFrame([
            # 2 target lines (consumed small 129/1, bought medium 129/2 at carton prices 9,000 & 6,000)
            _synth_rice_row("18", 1, grappe=1, product=16, qty=6.0, cons=(129, 1), last=(129, 2), count=1.0, bill=9000.0),
            _synth_rice_row("18", 2, grappe=2, product=16, qty=4.0, cons=(129, 1), last=(129, 2), count=1.0, bill=6000.0),
            # 3 ordinary medium purchases @ 200 XOF
            _synth_rice_row("18", 3, grappe=1, product=16, qty=2.0, cons=(129, 2), last=(129, 2), count=1.0, bill=200.0),
            _synth_rice_row("18", 4, grappe=1, product=16, qty=2.0, cons=(129, 2), last=(129, 2), count=1.0, bill=200.0),
            _synth_rice_row("18", 5, grappe=2, product=16, qty=2.0, cons=(129, 2), last=(129, 2), count=1.0, bill=200.0),
            # 3 small-packet purchases @ 150 XOF
            _synth_rice_row("18", 6, grappe=1, product=16, qty=3.0, cons=(129, 1), last=(129, 1), count=1.0, bill=150.0),
            _synth_rice_row("18", 7, grappe=1, product=16, qty=3.0, cons=(129, 1), last=(129, 1), count=2.0, bill=300.0),
            _synth_rice_row("18", 8, grappe=2, product=16, qty=3.0, cons=(129, 1), last=(129, 1), count=1.0, bill=150.0),
        ])
        cover = pd.DataFrame([
            (1, 1, "Alpha Urbain"),
            (2, 2, "Beta Rural"),
        ], columns=["grappe", "menage", "stratum_label"])

        res = audit.pasta_cross_unit_valuation_sensitivity(s07b, cover, nsu)
        s = res.summary
        assert s["n_medium_recent_paid"] == 5
        assert s["n_target"] == 2
        assert s["n_other_medium"] == 3
        assert s["other_medium_uv_median_xof"] == pytest.approx(200.0)
        assert s["all_target_exceed_multiple"] is True
        assert s["n_small_recent_paid"] == 3
        assert s["small_uv_median_xof"] == pytest.approx(150.0)
        # National ratio: 6 * 9000 * (1/3) + 4 * 6000 * (1/3) = 18000 + 8000 = 26000
        assert s["total_national_ratio_xof"] == pytest.approx(26_000.0)
        # Stratum ratio: 6 * 9000 * (1/5) + 4 * 6000 * 1 = 10800 + 24000 = 34800
        assert s["total_stratum_ratio_xof"] == pytest.approx(34_800.0)
        # Small median: (6 + 4) * 150 = 1500
        assert s["total_small_median_xof"] == pytest.approx(1_500.0)


class TestBuildClosureIsolation:
    """Prove zero cache-hash coupling via AST scan, registry check, and hash determinism."""

    def test_audit_module_not_imported_by_library_or_builders(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_burkina_rice_pasta_nsu_audit"
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(target in alias.name for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Build/library modules must not import {target}: {importers}"

    def test_no_build_transform_registration_and_deterministic_64hex_hashes(self):
        import lsms_library as ll

        for name, (fn, _tables) in _BUILD_TRANSFORMS.items():
            assert "_burkina_rice_pasta_nsu_audit" not in name
            assert "_burkina_rice_pasta_nsu_audit" not in getattr(fn, "__module__", ""), name

        bf = ll.Country("Burkina_Faso")
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        country_h1 = bf._table_cache_hash("food_acquired", bf.waves)
        country_h2 = bf._table_cache_hash("food_acquired", bf.waves)
        assert hex64.match(country_h1), country_h1
        assert country_h1 == country_h2

        for wave in ("2018-19", "2021-22"):
            w_h1 = bf[wave]._input_hash("food_acquired")
            w_h2 = bf[wave]._input_hash("food_acquired")
            assert hex64.match(w_h1), (wave, w_h1)
            assert w_h1 == w_h2


# ---------------------------------------------------------------------------
# Tier 2: Held-data L1 verification (GH #2130 & GH #2131)
# ---------------------------------------------------------------------------


@pytest.mark.requires_s3
class TestBurkinaHeldGH2130:
    def test_rice_kg_in_sack_counts_ratios_and_ehcvm_conso(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            res = audit.audit_burkina_rice_kg_in_sack_2021(include_conso=True, min_peers=3)
        s = res.summary

        assert s["panel_2054_excluded"] == 2
        assert s["eligible_peer_transactions"] == 2_939
        assert s["eligible_peers_by_component"] == {"Cross_Section": 1_995, "Panel": 944}
        assert s["eligible_comparisons"] == 371
        assert s["eligible_comparisons_by_component"] == {"Cross_Section": 255, "Panel": 116}
        assert s["comparisons_with_any_peer"] == 328
        assert s["comparisons_with_min_peers"] == 185

        # The 14 count==sack_kg purchases
        assert s["n_count_equals_sack_kg"] == 14
        assert s["flagged_by_component"] == {"Cross_Section": 6, "Panel": 8}
        assert s["flagged_distinct_clusters"] == 14
        assert s["flagged_valued_876"] == 0
        assert s["flagged_all_ratio_as_sack_lt_0_10"] is True
        assert s["flagged_all_ratio_as_kg_in_0_80_1_25"] is True

        u136 = s["flagged_by_unit"][136]
        assert u136["n_flagged"] == 6
        assert u136["n_with_min_peers"] == 5
        assert u136["median_ratio_as_sack_all"] == pytest.approx(0.0396, abs=1e-3)
        assert u136["median_ratio_as_kg_all"] == pytest.approx(0.9889, abs=1e-3)
        assert u136["median_ratio_as_sack_min_peers"] == pytest.approx(0.040, abs=1e-3)

        u138 = s["flagged_by_unit"][138]
        assert u138["n_flagged"] == 8
        assert u138["n_with_min_peers"] == 2
        assert u138["median_ratio_as_sack_all"] == pytest.approx(0.020, abs=1e-3)
        assert u138["median_ratio_as_kg_all"] == pytest.approx(1.000, abs=1e-3)

        # The 178 ordinary sack-count controls with >= 3 peers
        assert s["other_with_min_peers"] == 178
        assert s["other_min_peers_within_2x_as_sack"] == 177
        assert s["other_min_peers_within_2x_as_kg"] == 1
        assert s["other_with_any_peer"] == 314
        assert s["other_any_peer_within_2x_as_sack"] == 312
        assert s["other_any_peer_within_2x_as_kg"] == 1

        # INSD ehcvm_conso cross-check: all 14 rows have modep==1 and match kg/peer scale, NOT sack scale
        assert s["conso_flagged_matched"] == 14
        assert s["conso_flagged_median_depan_over_kg"] == pytest.approx(1.0192, abs=0.05)
        assert s["conso_flagged_median_depan_over_peer"] == pytest.approx(1.0152, abs=0.05)
        assert s["conso_flagged_min_depan_over_sack"] > 20.0
        assert s["conso_other_min_peers_matched"] == 178
        assert s["conso_other_min_peers_median_depan_over_sack"] == pytest.approx(1.0457, abs=0.05)

    def test_broader_sized_unit_markings_across_waves(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            sized = audit.audit_burkina_sized_unit_markings()
        u = sized.by_unit
        # 2018-19: 142 judged across Sac 5/25/50/100 kg, 0 flagged.
        u18 = u.loc[u["t"] == "2018-19"]
        assert int(u18["judged"].sum()) == 142
        assert int(u18["flagged"].sum()) == 0
        # 2021-22: 336 Panel (19 flagged, 0 valued_876) + 721 Cross_Section (8 flagged, 0 valued_876).
        u21_p = u.loc[(u["t"] == "2021-22") & (u["component"] == "Panel")]
        u21_cs = u.loc[(u["t"] == "2021-22") & (u["component"] == "Cross_Section")]
        assert int(u21_p["judged"].sum()) == 336
        assert int(u21_p["flagged"].sum()) == 19
        assert int(u21_p["flagged_valued_876"].sum()) == 0
        assert int(u21_cs["judged"].sum()) == 721
        assert int(u21_cs["flagged"].sum()) == 8
        assert int(u21_cs["flagged_valued_876"].sum()) == 0
        # Verify Burkina codebook: Bidon (106) and Bouteille (113) carry no printed volume.
        assert sized.container_codebook["2021-22"].get(106) == "Bidon"
        assert sized.container_codebook["2021-22"].get(113) == "Bouteille"


@pytest.mark.requires_s3
class TestBurkinaHeldGH2131:
    def test_nsu_pasta_cell_and_full_table_multiscale_census(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            nsu = audit.audit_burkina_nsu_multiscale()
        s = nsu.summary

        # Exact #2131 pasta medium packet figures
        assert s["pasta_medium_rows"] == 26
        assert len(nsu.pasta_strata) == 26
        assert s["pasta_medium_min_g"] == pytest.approx(200.0)
        assert s["pasta_medium_max_g"] == pytest.approx(10_000.0)
        assert s["pasta_medium_median_g"] == pytest.approx(225.25)
        assert s["pasta_medium_q25_g"] == pytest.approx(200.0)
        assert s["pasta_medium_q75_g"] == pytest.approx(7_281.25)
        assert s["pasta_medium_over_1kg"] == 9
        assert s["pasta_small_median_g"] == pytest.approx(200.0)
        assert s["pasta_medium_strata_gt_large"] == 5
        assert int(nsu.pasta_strata["medium_gt_1kg"].sum()) == 9
        assert int(nsu.pasta_strata["medium_gt_large"].sum()) == 5
        # Pasta medium packet has the single highest IQR/median in the entire Burkina NSU table!
        assert s["pasta_medium_iqr_rank"] == 1
        assert s["pasta_medium_iqr_over_median"] == pytest.approx(31.4373, abs=1e-3)

        # Full Burkina NSU census
        assert s["total_cells"] == 1_266
        assert s["several_scales_cells"] == 130
        assert s["high_iqr_cells"] == 13
        assert s["both_scale_and_iqr_cells"] == 13
        assert s["medium_cells_total"] == 340
        assert s["medium_cells_with_stratum_gt_large"] == 115
        assert s["total_product_unit_keys"] == 655
        assert s["graded_product_unit_keys"] == 323
        assert s["national_inverted_product_unit_keys"] == 56
        assert s["flagged_multiscale_or_inversion_cells"] == 232
        assert s["flagged_any_guard_cells"] == 366

    def test_2018_pasta_seven_targets_and_three_valuation_totals(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            sens = audit.audit_burkina_pasta_2018_sensitivity(include_conso=True)
        s = sens.summary

        assert s["n_medium_recent_paid"] == 412
        assert s["n_target"] == 7
        assert s["n_other_medium"] == 405
        assert s["target_uv_median_xof"] == pytest.approx(10_000.0)
        assert s["target_uv_min_xof"] == pytest.approx(3_250.0)
        assert s["target_uv_max_xof"] == pytest.approx(11_000.0)
        assert s["other_medium_uv_median_xof"] == pytest.approx(200.0)
        assert s["all_target_exceed_multiple"] is True
        assert s["n_small_recent_paid"] == 599
        assert s["small_uv_median_xof"] == pytest.approx(150.0)
        assert s["total_remainder_packets"] == pytest.approx(68.0)

        # Exact three hypothetical totals in GH #2131
        assert s["total_national_ratio_xof"] == pytest.approx(578_912.32, abs=1.0)
        assert s["total_stratum_ratio_xof"] == pytest.approx(239_709.33, abs=1.0)
        assert s["total_small_median_xof"] == pytest.approx(10_200.0, abs=1e-6)

        # INSD ehcvm_conso 2018-19 corroborates small-packet pricing (~174-190 XOF/packet)
        assert s["conso_target_matched"] == 7
        assert s["total_conso_weekly_depan_xof"] == pytest.approx(12_105.83, abs=1.0)

    def test_served_pasta_medium_exposure_and_carton_split(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = audit.audit_burkina_served_pasta_medium()

        r18 = served.loc[(served["t"] == "2018-19") & (served["component"] == "all")].iloc[0]
        assert int(r18["total_rows"]) == 492
        assert int(r18["purchased_rows"]) == 478
        assert int(r18["inkind_rows"]) == 14
        assert float(r18["kg_per_unit_served"]) == pytest.approx(0.22525)
        assert r18["kg_factor_sources"] == "survey_kg"
        assert float(r18["total_quantity_kg"]) == pytest.approx(449.1485, abs=0.05)
        assert int(r18["priced_purchased_rows"]) == 404
        assert int(r18["single_packet_priced_rows"]) == 402
        assert int(r18["carton_priced_rows"]) == 2
        assert float(r18["carton_expenditure_xof"]) == pytest.approx(83_000.0)

        r21 = served.loc[(served["t"] == "2021-22") & (served["component"] == "all")].iloc[0]
        assert int(r21["total_rows"]) == 901
        assert int(r21["purchased_rows"]) == 844
        assert int(r21["inkind_rows"]) == 57
        assert float(r21["kg_per_unit_served"]) == pytest.approx(0.22525)
        assert r21["kg_factor_sources"] == "survey_kg"
        assert float(r21["total_quantity_kg"]) == pytest.approx(873.29425, abs=0.05)
        assert int(r21["priced_purchased_rows"]) == 684
        assert int(r21["single_packet_priced_rows"]) == 684
        assert int(r21["carton_priced_rows"]) == 0
