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


# Baseline Benin cache hashes at pinned commit 7742cbcd4 (before adding the
# unimported top-level audit module).  Every hash must remain identical.
BASELINE_COUNTRY_HASHES = {
    "assets": "a1129b74610a6e6dc6c43261f7ca58f7c4a430620f98696a79ecdced406c83cc",
    "cluster_features": "9a6075fed881c3171c4afe84bb6b27a03c17d41296a75bfb79bd6a21d9e80dfc",
    "community_prices": "aaa5bac2cd77c34148c1e991a6a7b1f630c1d79be89350755fd414bc622be985",
    "consumption": "34cf64c3f5c27e5ee4b9d48962b74895ccc1c5d5160a49b974ed0ff625f44c1d",
    "crop_production": "7c17cc6cc9a1288f2e59e0d5ed47de994980958ed13123e3ff1491743447a251",
    "farm_participation": "c3ebcfb76a3bfad314fea59ef6ee7881dadb97257798d42c133b43ff9f91d640",
    "food_acquired": "5c4d5353bca364a596f52cf960b0c9cd598a34edee0cb50f1a819e6bae946fbf",
    "food_security": "5a2253f0fa27795927d6c553b4e193367ec112f5aa8f87a58f7fca6807fe085d",
    "household_roster": "c4003bdc39ced0dd0ea81dacee031d7f8d55676e6dc1948138f47ea3f25da6cf",
    "housing": "facd69cdb08327225263c2bbabe9f2291fdbd334d6ff6e93772511bbdc8d366b",
    "individual_education": "257749231045f9d793adeb2ea56862bcedcfe2fcb7947239d5b40e45aa2ee4d9",
    "interview_date": "a375a4aa5374ef3dcee71a4fb17f219373ea7b0697db73e15bacd877c017c5cf",
    "livestock": "93dcf0ca4be72d8a99251b7276cff0c0e51b56b17717cd492f04e78d0201ef93",
    "panel_ids": "557e3f3248fa6339286809222f3bf929b31df21138515c50247aa396286c5426",
    "people_last7days": "f8e9d6294ebd8d908c8d80eca1742a7ed34e094f0a8b36db7dcd0208421b3dcd",
    "plot_features": "4fbfe1c012dbd6b9057dd7b0f89e2ea7d4f72c72a6d1e86c8623dc444620f8dc",
    "plot_inputs": "ed5a248dff0a407028f4fa7d78c2635a9f0ebbfc4199bbb12b46283482fc8e20",
    "plot_labor": "593d5bcf51bf5d22b17c8349a3a90e29602142d371983b45245719ef50db2ac3",
    "sample": "5e37e77aff15f303e921837ba201949c693d403e4debb12f957a5cba6da40e7b",
    "shocks": "cc6cf2e29095bdabe22856fe6a5302c1ada5bdf632d4b172fdc2daf847ec6d54",
    "subjective_well_being": "c5b2d787c271c88237d57a866766c9f5be3b604edc6e148a026d9a90dc33f936",
}

BASELINE_WAVE_HASHES = {
    "2018-19/assets": "5906b65d609f492ffbc989604d90e81e085e26af753998b930a4088af8125e4c",
    "2018-19/cluster_features": "31e73e2c35dae8c705451c40b5fddbb05cf77b8d7bfa3987973d73c0d3d5b6e3",
    "2018-19/community_prices": "899f0bdab8bb57c8e4b53712b06f32114cbfbf31a00932af432f1c0a9b050653",
    "2018-19/consumption": "9320130b37845a8a4e9b86ccf46c554f2fb44ef9e1b6a094cdf2704c5379e2d5",
    "2018-19/crop_production": "232be75c0f652ea9d1b6a6783ee0d342d1f35caedd0495df85b7067e4a41fbff",
    "2018-19/farm_participation": "e05b2da8d0ef31ee77dcb49f7774cc397b7dbc879eb61847cb08b0e6d0bf1fb7",
    "2018-19/food_acquired": "089689a6812e82bf103a85c59aee9824b5ce76607d9650bcfc2fefd605723c44",
    "2018-19/food_security": "a230a37c967537f3dbbcaa599078b78dc438c08442227ba075d1a2c74cf4b6ac",
    "2018-19/household_roster": "e4900a461c94a1d17b5188223248293fd9343a129476ff44f249294d3eabca51",
    "2018-19/housing": "d802591ca67646ab5faf4c7001c240848071350b57a032d2e1a305d6598b8eaf",
    "2018-19/individual_education": "37a16c91bb21d0dbd14a42539deae87f0bf80d241e30d431710c12b94660753c",
    "2018-19/interview_date": "08ea18cea90632e5a6d9589fe0dbc9c5a0a1e80b5286596efbb4b86383eb8d9a",
    "2018-19/livestock": "d4fa557a71d0ecbe3e366be42fbdbf85af97a8536f83dafe5cec034b301fab4d",
    "2018-19/people_last7days": "15dcaa0bdddab7dab2dc5114ecb7514d5fe78a65604b9bfa6ee2fc6b09641839",
    "2018-19/plot_features": "e57be66ae18de9577340d7ca42f90c6102c020cb854aa4fee8035d099b322648",
    "2018-19/plot_inputs": "75b9d80864115461c7c5a6b2b4def28b53399be0e1b1c20d7fb3b0e7ff5ed3d7",
    "2018-19/plot_labor": "b93694069cd852a07aef54dc5a44255b45fb1866d818f38efd902b4168e75d25",
    "2018-19/sample": "83f60d70e5cd2c2e82be2fd354f106ef511eb275a3331f9aa2ce1a4366345541",
    "2018-19/shocks": "83385fcb8a4203ff22a680a4884f34d57a7b582a55e0d27231f92c77aee930d8",
    "2018-19/subjective_well_being": "85965e3be4ef2fca3cbf6ae401cfacacc0c5583387fe71e30ceea48f971efe66",
    "2021-22/assets": "42c358afb1a7e40e15d0f59f66c0c2a6da4cb9b3d499963aba640e457dbd3cf7",
    "2021-22/cluster_features": "f07441dbd9bcb0f63000ab1fbc0d9bba055d210205ff3f9df0e583feb9a7303c",
    "2021-22/consumption": "f5c3de6350f9309b7565a724df0bcaba7cad0357b4413652c057b9a4c106d56d",
    "2021-22/crop_production": "4d37f37dd3e569f7f42778d8bcf70d2df733dbfb2d20376a7c04a85ca68be4cf",
    "2021-22/farm_participation": "28b48a6d37affa0d3137e06a3fde6aa185d0f50c067b66e671b8787b43cb55f5",
    "2021-22/food_acquired": "7778a1b6b525d57c89026ec37944693bb8b2623b0c0835fd7f54f6cb2567e646",
    "2021-22/food_security": "50f8bc3f017e5004fba9b19cdb6d9d1d6f454917c7327b0767ad46c0c502dfac",
    "2021-22/household_roster": "d1446545bebfc6681793e7db8af2b7e3f3acc19bae6200e5e377a49f8a2b1485",
    "2021-22/housing": "79a725f557dc1cf918a35b12b4a4d6422002bc02d6daa6e5588db79a0b5d526c",
    "2021-22/individual_education": "ec879e6563d7e19df42bbc3f0e58bf40a4b6b0e1e09bcc7f5356fe8feafdd8de",
    "2021-22/interview_date": "bdb0587513a5185caf9db61793dbe8ff1c08d5470e37615e3af862fb55c049a5",
    "2021-22/livestock": "a2f3d2962b669ff3f94eac4efff7a8a97f8fba05286390b8772a8a684ffdeb86",
    "2021-22/people_last7days": "3fa12a4e9a365d34c3bac145e4cd31e0e31b75f909a1942e06b91c05bc8eee9a",
    "2021-22/plot_features": "1ed93c1771cff9cf4fd52f673d51b787ea3da31a6a5d863a0a85425e6e8e4526",
    "2021-22/plot_inputs": "243e1a41f6d5113bfc9ec238b26ba256f838a5fc27539f755dc6c9c3dd9d872c",
    "2021-22/plot_labor": "891370b377813283d6ba3d13ef809f8bd8e61921bae2b229c9a0076d007f0163",
    "2021-22/sample": "4dd6bb756b358733865199ae27df2d6de58db5fb4585b1e3e1c460fd7a8ffe02",
    "2021-22/shocks": "40d6c9458b271ef1de6f3df122a50fbdaabf2276378ef9580d3846981b922c1e",
    "2021-22/subjective_well_being": "edfa8ef2fcb72788d07855631ae2decb9f22b1db82a71bb2ae19eb30e44d74bd",
}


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
    hashes = audit.benin_cache_hashes()
    assert hashes["country"] == BASELINE_COUNTRY_HASHES
    assert hashes["wave"] == BASELINE_WAVE_HASHES
