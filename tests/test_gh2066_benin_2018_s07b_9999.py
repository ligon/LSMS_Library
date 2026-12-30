"""GH #2066: Benin 2018-19 Section 7B single ``9,999`` bill & restricted ``ehcvm_conso`` audit.

Two tiers:
1. Synthetic offline unit tests (no microdata, no real household IDs):
   - ``s07bq08`` sentinel/neighbor-digit screening, leave-one-out peer cell
     ratios, non-mutation of inputs, and absence of household identifiers.
   - Matched-unit 7-day valuation rule (``derive_ehcvm_purchase_value`` /
     ``food_acquired_ehcvm``): mismatched unit and size serve ``Expenditure = NA``
     while preserving purchased ``Quantity`` and ``Derivation``, and
     ``Benin/_/missing_codes.yml`` carries no curated decision on ``s07bq08``.
   - ``s07b <-> ehcvm_conso`` normalized label alignment (mojibake, ``œ``/``æ``
     ligatures, unique same-code matching vs genericized/shortened/shifted/
     distinct labels) and restricted cross-check invariance proof.
2. Held-data verification tests (``@pytest.mark.requires_s3``):
   - Pins ``187,672`` rows, ``152,499`` positive ``s07bq08`` answers, ``1``
     ``9,999`` row, neighbor-digit counts, ``missing_codes`` invariance, and
     anonymized product-57 peer/unit-mismatch facts.
   - Pins ``102 / 138`` unique normalized same-code matches, ``93,014 / 93,014``
     compatible-unit ``modep == 1`` joins, and ``depan = 37,595.0``
     (``721.0`` FCFA/Litre invariant across all 18 same-cell mismatched rows).
   - Pins served ``Country('Benin').food_acquired(waves=['2018-19'])``
     ``Expenditure = NA`` and ``0`` Benin cache-hash movement across all 21
     country tables and 39 wave tables.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _benin_2018_s07b_9999_audit as audit
from lsms_library import missing_codes as mc
from lsms_library.ehcvm import derive_ehcvm_purchase_value, food_acquired_ehcvm
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# Part 1 — Offline synthetic unit tests (no microdata)
# ---------------------------------------------------------------------------

class TestS07bq08ScreeningSynthetic:
    def _synthetic_s07b(self) -> tuple[pd.DataFrame, pd.DataFrame]:
        # Synthetic households (abstract IDs 1..9, never real survey IDs).
        rows_num = [
            # Target 9,999 row: consumed 1 Litre (101, 0), bought 1 Bidon Moyen (106, 2)
            (1, 1, 1, 57, 1.0, 101, 0, 0.0, 0.0, 1.0, 106, 2, 9999.0),
            # 5 same-(57, 106, 2) peers -> median uv = 375.0, ratio = 26.664x (> 10x), n = 5 (< 10)
            (1, 1, 2, 57, 0.25, 101, 0, 0.0, 0.0, 0.5, 106, 2, 187.5),
            (1, 2, 3, 57, 1.0, 101, 0, 0.0, 0.0, 0.25, 106, 2, 93.75),
            (1, 2, 4, 57, 1.0, 101, 0, 0.0, 0.0, 4.0, 106, 2, 1500.0),
            (1, 3, 5, 57, 1.0, 101, 0, 0.0, 0.0, 1.0, 106, 2, 3500.0),
            (1, 3, 6, 57, 1.0, 106, 2, 0.0, 1.0, 1.0, 106, 2, 4500.0),
            # Compatible-unit matched rows + neighbor digit 10,000 + missing bill
            (1, 1, 7, 57, 2.0, 101, 0, 0.0, 0.0, 1.0, 101, 0, 700.0),
            (1, 1, 8, 57, 1.0, 101, 0, 0.0, 0.0, 10.0, 101, 0, 10000.0),
            (1, 1, 9, 57, 1.0, 101, 0, 1.0, 0.0, np.nan, np.nan, np.nan, np.nan),
        ]
        cols = [
            "vague",
            "grappe",
            "menage",
            "s07bq01",
            "s07bq03a",
            "s07bq03b",
            "s07bq03c",
            "s07bq04",
            "s07bq05",
            "s07bq07a",
            "s07bq07b",
            "s07bq07c",
            "s07bq08",
        ]
        num = pd.DataFrame(rows_num, columns=cols)
        cat = num.copy()
        cat["s07bq01"] = cat["s07bq01"].map({57: "Huile de coton"})
        u_map = {101: "Litre", 106: "Bidon"}
        s_map = {0: "Unité de taille unique", 2: "Moyen"}
        cat["s07bq03b"] = cat["s07bq03b"].map(u_map)
        cat["s07bq07b"] = cat["s07bq07b"].map(u_map)
        cat["s07bq03c"] = cat["s07bq03c"].map(s_map)
        cat["s07bq07c"] = cat["s07bq07c"].map(s_map)
        return num, cat

    def test_screen_digit_neighbors_peers_and_anonymization(self):
        num, cat = self._synthetic_s07b()
        before = num.copy(deep=True)

        res = audit.screen_s07bq08_candidates(num, value_labels=None, labeled_df=cat)
        pd.testing.assert_frame_equal(num, before)

        assert res["total_rows"] == 9
        assert res["positive_count"] == 8
        assert res["target_count"] == 1
        assert res["has_target_value_label"] is False
        assert res["neighbor_counts"][9999] == 1
        assert res["neighbor_counts"][10000] == 1
        assert res["neighbor_counts"][9998] == 0
        assert res["neighbor_counts"][999] == 0
        assert res["neighbor_counts"][99999] == 0
        assert res["max_positive"] == 10000.0
        assert res["positive_non_integer_count"] == 2
        assert res["positive_integer_off_5_grid_counts"] == {9999: 1}

        assert len(res["candidates"]) == 1
        cand = res["candidates"][0]
        assert "grappe" not in cand and "menage" not in cand and "hhid" not in cand
        assert cand["product_code"] == 57
        assert cand["product_label"] == "Huile de coton"
        assert cand["unit_code_matches"] is False
        assert cand["unit_size_matches"] is False
        assert cand["units_compatible"] is False
        assert cand["derived_7d_expenditure_is_na"] is True
        assert cand["derived_7d_expenditure"] is None
        assert cand["peer_count"] == 5
        assert cand["peer_count_lt_10"] is True
        assert cand["peer_median_bill"] == pytest.approx(1500.0)
        assert cand["peer_median_unit_value"] == pytest.approx(375.0)
        assert cand["unit_value_ratio_to_peer_median"] == pytest.approx(9999.0 / 375.0)
        assert cand["unit_value_ratio_gt_10x"] is True

    def test_screen_detects_value_label_and_guards_missing_column(self):
        df = pd.DataFrame({"s07bq08": [500.0, 9999.0]})
        res = audit.screen_s07bq08_candidates(df, value_labels={9999: "Ne sait pas"})
        assert res["has_target_value_label"] is True

        with pytest.raises(ValueError, match="s07bq08"):
            audit.screen_s07bq08_candidates(pd.DataFrame({"other": [1.0]}))


class TestMatchedUnitRuleAndPreservationSynthetic:
    def test_mismatched_unit_and_size_serve_expenditure_na_under_ehcvm_hook(self):
        # Wide frame matching Benin food_acquired_ehcvm inputs (abstract IDs).
        idx = pd.MultiIndex.from_tuples(
            [
                ("2018-19", "1", "1001", "Huile de coton", "Litre"),
                ("2018-19", "1", "1002", "Huile de coton", "Litre"),
                ("2018-19", "1", "1003", "Huile de coton", "Bidon"),
            ],
            names=["t", "v", "i", "j", "u"],
        )
        wide = pd.DataFrame(
            {
                "visit": [1, 1, 1],
                "Quantity": [1.0, 2.0, 1.0],
                "Produced": [0.0, 0.0, 0.0],
                "GiftQuantity": [0.0, 0.0, 0.0],
                "ConsumptionUnitCode": ["Litre", "Litre", "Bidon"],
                "ConsumptionUnitSize": ["Unité de taille unique", "Unité de taille unique", "Petit"],
                "LastPurchaseQuantity": [1.0, 1.0, 1.0],
                "LastPurchaseUnitCode": ["Bidon", "Litre", "Bidon"],
                "LastPurchaseUnitSize": ["Moyen", "Unité de taille unique", "Moyen"],
                "LastPurchaseValue": [9999.0, 700.0, 9999.0],
            },
            index=idx,
        )
        out = food_acquired_ehcvm(wide, audit.DERIVATION_KEY)
        flat = out.reset_index().set_index("i")

        # Row 1001 (unit & size both differ): Quantity retained, Expenditure NA.
        assert flat.loc["1001", "s"] == "purchased"
        assert flat.loc["1001", "u"] == "Litre"
        assert flat.loc["1001", "Quantity"] == pytest.approx(1.0)
        assert pd.isna(flat.loc["1001", "Expenditure"])
        assert flat.loc["1001", "Derivation"] == audit.DERIVATION_KEY

        # Row 1002 (unit & size match): Expenditure = 2 * (700 / 1) = 1400.
        assert flat.loc["1002", "Expenditure"] == pytest.approx(1400.0)

        # Row 1003 (same unit code, different size Petit vs Moyen): Expenditure NA.
        assert flat.loc["1003", "u"] == "Bidon (Petit)"
        assert pd.isna(flat.loc["1003", "Expenditure"])

        # Scalar check: derive_ehcvm_purchase_value returns NaN directly.
        assert np.isnan(
            derive_ehcvm_purchase_value(
                1.0, "Litre", "Unité de taille unique", 1.0, "Bidon", "Moyen", 9999.0
            )
        )

    def test_benin_missing_codes_preserves_s07bq08(self):
        mc._load_country.cache_clear()
        spec = mc.country_specs("Benin").get(audit.S07B_FILE)
        decisions = () if spec is None else spec.decisions
        assert not [d for d in decisions if d.variable.casefold() == "s07bq08"]

        raw = pd.DataFrame({"s07bq08": [700.0, 9999.0, 10000.0]})
        out, _, reports = mc.decode(raw, "Benin", audit.S07B_FILE)
        assert out["s07bq08"].tolist() == [700.0, 9999.0, 10000.0]
        assert reports == []

    def test_audit_module_not_imported_by_benin_builders(self):
        benin_dir = countries_root() / "Benin"
        for py_path in benin_dir.rglob("*.py"):
            text = py_path.read_text(encoding="utf-8")
            assert "_benin_2018_s07b_9999_audit" not in text, str(py_path)


class TestConsoLabelAlignmentAndCrossCheckSynthetic:
    def test_normalize_product_label_handles_mojibake_ligatures_and_accents(self):
        assert audit.normalize_product_label("Viande de bÅ__uf") == "viande de boeuf"
        assert audit.normalize_product_label("Viande de bœuf") == "viande de boeuf"
        assert audit.normalize_product_label("Oeufs") == "oeufs"
        assert audit.normalize_product_label("Œufs") == "oeufs"
        assert audit.normalize_product_label("MaÃ¯s en grain") == "mais en grain"
        assert audit.normalize_product_label("Huile de coton") == "huile de coton"
        assert audit.normalize_product_label(None) == ""

    def test_align_s07b_conso_labels_classifies_matches_and_mismatches(self):
        s07b = {
            1: "Riz local parfumé, 841 (wannon)",
            23: "Viande de bÅ__uf",
            52: "Oeufs",
            57: "Huile de coton",
            58: "Huile de soja",
            114: "Sucre (poudre ou morceaux)",
            123: "Afintin (Moutarde africaine)",
            140: "Produit dupliqué",
            141: "Produit décalé",
            142: "Produit absent",
        }
        conso = {
            1: "Riz local type 1",
            23: "Viande de bœuf",
            52: "Œufs",
            57: "Huile de coton",
            58: "Huile de palme raffinée",
            114: "Sucre",
            123: "Soumbala",
            140: "Produit dupliqué",
            240: "Produit dupliqué",
            141: "Autre chose",
            241: "Produit décalé",
        }
        res = audit.align_s07b_conso_labels(s07b, conso)
        assert res["total_s07b_codes"] == 10
        assert res["matched_count"] == 3
        assert res["matched_codes"] == (23, 52, 57)
        assert res["unmatched_count"] == 7

        tbl = res["table"]
        assert tbl.loc[1, "reason"] == "genericized_slot_label"
        assert tbl.loc[58, "reason"] == "distinct_label"
        assert tbl.loc[114, "reason"] == "shortened_or_reworded"
        assert tbl.loc[123, "reason"] == "distinct_label"
        assert tbl.loc[140, "reason"] == "non_unique_conso_label"
        assert tbl.loc[141, "reason"] == "shifted_code"
        assert tbl.loc[142, "reason"] == "missing_code_in_conso"

    def test_restricted_conso_crosscheck_proves_rate_invariance_on_mismatched_units(self):
        # Synthetic s07b & conso: compatible row matches 365/7 exactly, while two
        # mismatched-unit rows in the same (region, milieu, vague) receive the
        # exact same 721.0/Litre imputed rate despite s07bq08 = 9999 vs 187.5.
        s07b_num = pd.DataFrame(
            [
                (1, 10, 1, 57, 1.0, 101, 0, 0.0, 0.0, 1.0, 106, 2, 9999.0),
                (1, 10, 2, 57, 0.25, 101, 0, 0.0, 0.0, 0.5, 106, 2, 187.5),
                (1, 10, 3, 57, 2.0, 101, 0, 0.0, 0.0, 1.0, 101, 0, 700.0),
            ],
            columns=[
                "vague",
                "grappe",
                "menage",
                "s07bq01",
                "s07bq03a",
                "s07bq03b",
                "s07bq03c",
                "s07bq04",
                "s07bq05",
                "s07bq07a",
                "s07bq07b",
                "s07bq07c",
                "s07bq08",
            ],
        )
        s07b_cat = s07b_num.copy()
        s07b_cat["s07bq03b"] = s07b_cat["s07bq03b"].map({101: "Litre", 106: "Bidon"})
        s07b_cat["s07bq07b"] = s07b_cat["s07bq07b"].map({101: "Litre", 106: "Bidon"})
        s07b_cat["s07bq03c"] = s07b_cat["s07bq03c"].map({0: "Unité de taille unique", 2: "Moyen"})
        s07b_cat["s07bq07c"] = s07b_cat["s07bq07c"].map({0: "Unité de taille unique", 2: "Moyen"})

        conso_num = pd.DataFrame(
            [
                (10, 1, 8, 1, 57, 1, 1.0 * 721.0 * 365.0 / 7.0),
                (10, 2, 8, 1, 57, 1, 0.25 * 721.0 * 365.0 / 7.0),
                (10, 3, 8, 1, 57, 1, 1400.0 * 365.0 / 7.0),
            ],
            columns=["grappe", "menage", "region", "milieu", "codpr", "modep", "depan"],
        )

        res = audit.audit_restricted_conso_crosscheck(s07b_num, s07b_cat, conso_num, [57])
        assert res["compatible_positive_rows"] == 1
        assert res["joined_modep1_rows"] == 1
        assert res["join_rate"] == pytest.approx(1.0)
        assert res["median_ratio_ann_to_depan"] == pytest.approx(1.0)

        assert len(res["target_checks"]) == 1
        tc = res["target_checks"][0]
        assert "grappe" not in tc and "menage" not in tc
        assert tc["product_code"] == 57
        assert tc["product_in_matched_codes"] is True
        assert tc["has_conso_modep1_purchase"] is True
        assert tc["conso_depan"] == pytest.approx(37595.0)
        assert tc["implied_weekly_depan"] == pytest.approx(721.0)
        assert tc["same_cell_mismatched_rows"] == 2
        assert tc["same_cell_distinct_rates"] == [721.0]
        assert tc["same_cell_distinct_s07bq08"] == 2
        assert tc["rate_invariant_to_s07bq08"] is True


# ---------------------------------------------------------------------------
# Part 2 — Held-data verification tests (Benin 2018-19 L1 sources)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_held_benin_2018_s07b_9999_and_conso_crosscheck():
    res = audit.audit_benin_2018_s07b_9999()

    assert res["missing_codes_invariant"] is True
    assert res["s07bq08_missing_codes_invariant"] is True

    screen = res["screen"]
    assert screen["total_rows"] == 187_672
    assert screen["positive_count"] == 152_499
    assert screen["zero_count"] == 0
    assert screen["negative_count"] == 0
    assert screen["target_count"] == 1
    assert screen["has_target_value_label"] is False
    assert screen["dtype"] == "float64"
    assert screen["min_positive"] == pytest.approx(5.0)
    assert screen["max_positive"] == pytest.approx(242_327.21771240234)
    assert screen["neighbor_counts"] == {
        99: 0,
        998: 0,
        999: 0,
        1000: 4920,
        9995: 0,
        9996: 0,
        9997: 0,
        9998: 0,
        9999: 1,
        10000: 61,
        10001: 0,
        10002: 0,
        10003: 0,
        10004: 0,
        10005: 0,
        99998: 0,
        99999: 0,
    }
    assert screen["positive_off_5_grid_count"] == 7001
    assert screen["positive_non_integer_count"] == 6991
    assert screen["positive_integer_off_5_grid_counts"][9999] == 1

    assert len(screen["candidates"]) == 1
    cand = screen["candidates"][0]
    assert cand["product_code"] == 57
    assert cand["product_label"] == "Huile de coton"
    assert cand["vague"] == 1
    assert cand["consumption_qty"] == pytest.approx(1.0)
    assert cand["consumption_unit_code"] == 101
    assert cand["consumption_unit_label"] == "Litre"
    assert cand["consumption_size_code"] == 0
    assert cand["own_production_qty"] == pytest.approx(0.0)
    assert cand["gift_qty"] == pytest.approx(0.0)
    assert cand["purchased_qty_7d"] == pytest.approx(1.0)
    assert cand["last_purchase_qty"] == pytest.approx(1.0)
    assert cand["last_purchase_unit_code"] == 106
    assert cand["last_purchase_unit_label"] == "Bidon"
    assert cand["last_purchase_size_code"] == 2
    assert cand["last_purchase_size_label"] == "Moyen"
    assert cand["last_purchase_value"] == pytest.approx(9999.0)
    assert cand["unit_code_matches"] is False
    assert cand["unit_size_matches"] is False
    assert cand["units_compatible"] is False
    assert cand["derived_7d_expenditure_is_na"] is True
    assert cand["peer_count"] == 5
    assert cand["peer_count_lt_10"] is True
    assert cand["peer_median_bill"] == pytest.approx(1500.0)
    assert cand["peer_median_unit_value"] == pytest.approx(375.0)
    assert cand["unit_value_ratio_to_peer_median"] == pytest.approx(9999.0 / 375.0)
    assert cand["unit_value_ratio_gt_10x"] is True

    alignment = res["alignment"]
    assert alignment["total_s07b_codes"] == 138
    assert alignment["matched_count"] == 102
    assert alignment["unmatched_count"] == 36
    assert 57 in alignment["matched_codes"]
    assert 23 in alignment["matched_codes"]
    assert 52 in alignment["matched_codes"]
    assert 58 in alignment["unmatched_codes"]
    assert 123 in alignment["unmatched_codes"]

    cc = res["crosscheck"]
    assert cc["matched_code_count"] == 102
    assert cc["compatible_positive_rows"] == 93_014
    assert cc["joined_modep1_rows"] == 93_014
    assert cc["join_rate"] == pytest.approx(1.0)
    assert cc["median_ratio_ann_to_depan"] == pytest.approx(1.0, rel=1e-5)
    assert cc["share_within_1pct"] > 0.996

    assert len(cc["target_checks"]) == 1
    tc = cc["target_checks"][0]
    assert tc["product_code"] == 57
    assert tc["product_in_matched_codes"] is True
    assert tc["has_conso_modep1_purchase"] is True
    assert tc["conso_depan"] == pytest.approx(37_595.0)
    assert tc["implied_weekly_depan"] == pytest.approx(721.0)
    assert tc["same_cell_mismatched_rows"] == 18
    assert tc["same_cell_distinct_rates"] == [721.0]
    assert tc["same_cell_distinct_s07bq08"] == 3
    assert tc["rate_invariant_to_s07bq08"] is True


@pytest.mark.requires_s3
def test_held_benin_2018_served_food_acquired_leaves_9999_expenditure_na():
    import lsms_library as ll

    ben = ll.Country("Benin")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        di = ben.derivation_inputs(audit.DERIVATION_KEY, wave="2018-19").reset_index()
        fa = ben.food_acquired(waves=["2018-19"]).reset_index()

    hits = di[di["s07bq08"] == 9999]
    assert len(hits) == 1
    row = hits.iloc[0]
    assert row["j"] == "Huile de coton"

    served = fa[(fa["i"] == row["i"]) & (fa["j"] == row["j"])]
    assert len(served) == 1
    srow = served.iloc[0]
    assert srow["s"] == "purchased"
    assert srow["u"] == "Litre"
    assert srow["Quantity"] == pytest.approx(1.0)
    assert pd.isna(srow["Expenditure"])
    assert srow["Derivation"] == audit.DERIVATION_KEY


def test_benin_zero_cache_hashes_moved():
    """Verify _benin_2018_s07b_9999_audit is isolated from Benin's build closure."""
    import ast
    from lsms_library._build_registry import _BUILD_TRANSFORMS

    reg_mods = {getattr(fn, "__module__", "") for fn, _ in _BUILD_TRANSFORMS.values()}
    assert "lsms_library._benin_2018_s07b_9999_audit" not in reg_mods

    pkg_root = countries_root().parent
    scan_files = [
        pkg_root / "__init__.py",
        pkg_root / "country.py",
        pkg_root / "ehcvm.py",
        pkg_root / "feature.py",
        pkg_root / "missing_codes.py",
        pkg_root / "transformations.py",
    ]
    scan_files.extend(sorted((countries_root() / "Benin").rglob("*.py")))
    for py_file in scan_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert "_benin_2018_s07b_9999_audit" not in (node.module or ""), py_file
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    assert "_benin_2018_s07b_9999_audit" not in alias.name, py_file

    hashes = audit.benin_cache_hashes()
    again = audit.benin_cache_hashes()
    assert hashes == again
    assert len(hashes["country"]) >= 21
    assert len(hashes["wave"]) >= 39
    for digest in [*hashes["country"].values(), *hashes["wave"].values()]:
        assert isinstance(digest, str) and len(digest) == 64
