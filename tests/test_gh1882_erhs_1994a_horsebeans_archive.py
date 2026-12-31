"""GH #1882: EthiopiaRHS 1994a Horse Beans, harvest windows and ``area_output_94``.

Offline tests put synthetic frames through the household join, the ``land1all`` area
comparison, the SPSS recode reader and the raw-harvest helpers, and check that no build
path imports the module.  ``requires_s3`` tests pin the counts on the held files.  The
raw harvest file (``r1p2s4t5.tab``) is not held, so its helpers are tested on synthetic
frames only.
"""
from __future__ import annotations

import ast
import pathlib
import re
import warnings

import pandas as pd
import pytest

from lsms_library import _erhs_1994a_horsebeans_audit as audit

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


def _synthetic_ao94() -> pd.DataFrame:
    df = pd.DataFrame({
        "q1c": [701, 701, 702],
        "hhid": [901, 902, 901],
        "q5": [901, 902, 901],
        "paid": [701, 701, 702],
        "_merge": [3, 3, 1],
    })
    for stub, _, _ in audit.SERVED_9_CROPS:
        df[f"{stub}ha94"] = pd.Series([pd.NA, pd.NA, pd.NA], dtype="Float64")
        df[f"{stub}prd94"] = pd.Series([pd.NA, pd.NA, pd.NA], dtype="Float64")
        df[f"{stub}yld94"] = pd.Series([pd.NA, pd.NA, pd.NA], dtype="Float64")
    # HH (701, 901): Barley Meher 0.5 ha, 200 kg; Maize Meher 0.25 ha, 150 kg
    df.loc[0, "barlha94"] = 0.5
    df.loc[0, "barlprd94"] = 200.0
    df.loc[0, "barlyld94"] = 400.0
    df.loc[0, "maizha94"] = 0.25
    df.loc[0, "maizprd94"] = 150.0
    df.loc[0, "maizyld94"] = 600.0
    # HH (701, 902): White Teff prd-only (area sits in q21_8m overflow)
    df.loc[1, "wtefprd94"] = 100.0
    # HH (702, 901): Maize Belg-only (q21_2 == 2): ha present, prd NaN
    df.loc[2, "maizha94"] = 0.4
    return df


def _synthetic_land1() -> pd.DataFrame:
    return pd.DataFrame({
        "q1c": [701, 701, 701, 702],
        "q5": [901, 901, 902, 901],
        "q21_1": [1, 2, 1, 1],
        "q21_2": [1, 3, 3, 2],
        "q21_8a": [3, 5, 9, 5],
        "q21_8bha": [0.5, 0.25, 0.3, 0.4],
        "q21_8c": [9, pd.NA, 13, pd.NA],
        "q21_8dha": [0.2, pd.NA, 0.1, pd.NA],
        "q21_8e": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8fha": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8g": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8hha": [pd.NA, pd.NA, pd.NA, pd.NA],
        # Slot 5 crop omitted from area_output_94 *ha94
        "q21_8i": [4, pd.NA, pd.NA, pd.NA],
        "q21_8jha": [0.15, pd.NA, pd.NA, pd.NA],
        "q21_8k": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8lha": [pd.NA, pd.NA, pd.NA, pd.NA],
        # Belg overflow slot carrying White Teff for (701, 902)
        "q21_8m": [pd.NA, pd.NA, 1, pd.NA],
        "q21_8nha": [pd.NA, pd.NA, 0.5, pd.NA],
        "q21_8o": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8pha": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8q": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8rha": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8s": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8tha": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8u": [pd.NA, pd.NA, pd.NA, pd.NA],
        "q21_8vha": [pd.NA, pd.NA, pd.NA, pd.NA],
    })


class TestOfflineERHS1994aAudit:
    def test_raw_harvest_reconciliation_and_unit_conversion(self):
        ao = _synthetic_ao94()
        # Synthetic r1p2s4t5-shaped raw harvest: metric (1=kg, 2=quintal) and local (5=Kunna)
        raw = pd.DataFrame({
            "q1c": [701, 701, 701, 701, 701, 702],
            "q5": [901, 901, 901, 902, 902, 901],
            "q24_1": [3, 5, 9, 1, 9, 13],
            "q24_1a": [2.0, 150.0, 1.5, 1.0, 4.0, 30.0],
            "q24_1b": [2, 1, 2, 2, 5, 1],
        })
        recon = audit.reconcile_raw_harvest_with_aggregate(raw, ao).set_index("stub")
        assert int(recon.loc["barl", "kg_exact_match_hhs"]) == 1
        assert int(recon.loc["maiz", "kg_exact_match_hhs"]) == 1
        assert int(recon.loc["wtef", "kg_exact_match_hhs"]) == 1
        assert recon.loc["barl", "median_raw_to_ao_ratio"] == pytest.approx(1.0)
        assert int(recon.loc["sorg", "raw_rows"]) == 0

        pulses = audit.summarize_raw_harvest_pulses(raw).set_index("crop_code")
        # Code 9 (Beans): 2 HHs, 1 convertible (1.5 quintal = 150 kg), 1 unconverted (unit 5)
        assert int(pulses.loc[9, "n_hhs"]) == 2
        assert int(pulses.loc[9, "n_convertible_pos_rows"]) == 1
        assert pulses.loc[9, "convertible_sum_kg"] == pytest.approx(150.0)
        assert pulses.loc[9, "unconverted_unit_codes"] == [5]
        # Code 13 (Pulses): 1 HH, 30 kg convertible
        assert int(pulses.loc[13, "n_hhs"]) == 1
        assert pulses.loc[13, "convertible_sum_kg"] == pytest.approx(30.0)

        # A household with one unconvertible line is not compared on the rest of it.
        partial = pd.concat([raw, raw.iloc[[0]].assign(q24_1b=5)])
        recon = audit.reconcile_raw_harvest_with_aggregate(partial, ao).set_index("stub")
        assert int(recon.loc["barl", "kg_incomplete_hhs"]) == 1
        assert int(recon.loc["barl", "kg_compared_hhs"]) == 0
        assert int(recon.loc["barl", "kg_exact_match_hhs"]) == 0
        local = audit.summarize_raw_harvest_pulses(raw[raw["q24_1b"] == 5]).set_index("crop_code")
        assert pd.isna(local.loc[9, "convertible_sum_kg"])
        with pytest.raises(ValueError, match="non-integer"):
            audit.reconcile_raw_harvest_with_aggregate(raw.assign(q24_1b=1.5), ao)

    def test_ao94_keys_are_compared_by_row(self):
        ao = _synthetic_ao94()
        ok = audit.check_ao94_keys(ao)
        assert ok["hhid_equals_q5"] and ok["q1c_equals_paid"]
        assert ok["n_null"] == ok["n_duplicate_keys"] == 0
        # The same households with q5 swapped between two rows: the key sets still agree.
        swapped = ao.assign(q5=[902, 901, 901])
        assert audit.extract_hh_keys(swapped, "q1c", "q5") == audit.extract_hh_keys(ao)
        assert audit.check_ao94_keys(swapped)["hhid_equals_q5"] is False
        assert audit.check_ao94_keys(ao.assign(paid=[701, None, 702]))["q1c_equals_paid"] is False

    def test_household_key_join_validation_requires_both_pa_and_hh(self):
        left = pd.DataFrame({"q1c": [701, 702, 703], "q5": [900, 900, 901]})
        right = pd.DataFrame({"q1c": [701, 702, 704], "hhid": [900, 900, 901]})
        res = audit.household_join_summary(
            left, right, left_pa="q1c", left_hh="q5", right_pa="q1c", right_hh="hhid"
        )
        assert res["n_left"] == 3
        assert res["n_right"] == 3
        assert res["n_overlap"] == 2
        assert res["n_left_only"] == 1
        assert res["n_right_only"] == 1
        assert res["left_in_right_rate"] == pytest.approx(2.0 / 3.0)

    def test_land_reconciliation_slots_belg_asymmetry_and_food_crosscheck(self):
        ao = _synthetic_ao94()
        land = _synthetic_land1()
        rec = audit.reconcile_land_areas_with_aggregate(land, ao).set_index("stub")

        # Barley & Maize slots 1-4 match area_output_94 exactly
        assert int(rec.loc["barl", "exact_ha_match_slots1_4"]) == 1
        assert int(rec.loc["maiz", "exact_ha_match_slots1_4"]) == 2
        assert rec.loc["maiz", "max_ha_abs_diff_slots1_4"] == pytest.approx(0.0)
        # Wheat sits only in slot 5 -> excluded from ao94 *ha94
        assert int(rec.loc["wht", "ao_ha_nn"]) == 0
        assert int(rec.loc["wht", "land_slots5_6_hhs"]) == 1
        # Maize Belg-only (q21_2 == 2): in *ha94, absent from *prd94
        assert int(rec.loc["maiz", "belg_only_hhs"]) == 1
        assert int(rec.loc["maiz", "belg_only_in_ao_ha"]) == 1
        assert int(rec.loc["maiz", "belg_only_prd_pos"]) == 0
        # White Teff prd-only sits in Belg overflow slot q21_8m
        assert int(rec.loc["wtef", "ao_prd_only"]) == 1
        assert int(rec.loc["wtef", "prd_only_in_belg_overflow"]) == 1

        with pytest.raises(KeyError, match="q21_8m"):
            audit.reconcile_land_areas_with_aggregate(land.drop(columns="q21_8m"), ao)
        # A fractional code names no crop; it is not truncated to one.
        odd = land.assign(q21_8m=[9.5, pd.NA, 1, pd.NA], q21_8nha=[3.0, pd.NA, 0.5, pd.NA])
        assert audit.summarize_land_pulses(odd).set_index("crop_code").loc[9, "belg_overflow_rows"] == 0
        # Barley listed with no area is no area, not a match with a served zero.
        blank = land.assign(q21_8bha=[pd.NA, 0.25, 0.3, 0.4])
        zero = ao.assign(barlha94=[0.0, pd.NA, pd.NA])
        rec0 = audit.reconcile_land_areas_with_aggregate(blank, zero).set_index("stub")
        assert int(rec0.loc["barl", "exact_ha_match_slots1_4"]) == 0
        assert int(rec0.loc["barl", "only_in_ao_vs_slots1_4"]) == 1

        lp = audit.summarize_land_pulses(land).set_index("crop_code")
        assert int(lp.loc[9, "main_hhs"]) == 2
        assert lp.loc[9, "main_sum_ha"] == pytest.approx(0.5)
        assert int(lp.loc[13, "main_hhs"]) == 1

        food = pd.DataFrame({
            "q1c": [701, 701, 702],
            "q5": [901, 902, 901],
            "q36_1b": [122, 122, 122],
            "q36_2a": [pd.NA, pd.NA, 2.0],
            "q36_2c": [pd.NA, pd.NA, 4.0],
            "q36_3a": [3.0, 2.0, pd.NA],
        })
        fp, cross = audit.summarize_food_pulses_vs_land(food, land)
        assert int(fp.set_index("food_code").loc[122, "own_prod_hhs"]) == 2
        assert cross["overlap_hb_with_beans9"] == 2
        assert cross["share_hb_own_prod_planting_beans9"] == pytest.approx(1.0)

    def test_parse_sps_recode_extracts_pairs(self):
        sample = "RECODE q16_5c (13=9) (24=52) (31=40) (60=47) INTO item1234 ."
        parsed = audit.parse_sps_recode(sample, "q16_5c", "item1234")
        assert parsed == {13: 9, 24: 52, 31: 40, 60: 47}

    @pytest.mark.parametrize("text", [
        "RECODE q36_15b (13=9) INTO item1234 .",                    # another variable
        "RECODE q16_5c (13=9) INTO unit1234 .",                     # another target
        "RECODE q16_5c (13=9) .",                                   # no target
        "RECODE q16_5c (13=9) (13=8) INTO item1234 .",              # two targets
        "RECODE q16_5c (13=9) (ELSE=COPY) INTO item1234 .",
        "RECODE q16_5c (13 THRU 15=9) (24=52) INTO item1234 .",
        "RECODE q16_5c (13=9) INTO item1234 . RECODE q36_15b (122=9) INTO item1234 .",
        "COMPUTE item1234 = q16_5c .",
    ])
    def test_parse_sps_recode_refuses_another_statement(self, text):
        with pytest.raises(ValueError):
            audit.parse_sps_recode(text, "q16_5c", "item1234")

    def test_reference_docs_keep_questions_and_released_totals_apart(self):
        docs = audit.HARVEST_REFERENCE_PERIOD_DOCS
        assert "annual_crops" in docs["part2_sec4_meher"]
        assert docs["area_output_94"]["interval"].startswith("not stated")
        assert "annual_crops" not in docs["area_output_94"]

    def test_audit_module_not_imported_by_runtime_or_ethiopiarhs_builders(self):
        """Zero-build-closure / zero-cache-hash movement guard for GH #1882."""
        pkg_root = pathlib.Path(audit.__file__).resolve().parent
        target_name = "_erhs_1994a_horsebeans_audit"
        importers: list[str] = []
        for py in pkg_root.rglob("*.py"):
            if py.name == f"{target_name}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(target_name in alias.name for alias in node.names):
                        importers.append(str(py))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    names = [alias.name for alias in node.names]
                    if target_name in mod or target_name in names:
                        importers.append(str(py))
        assert importers == [], f"Runtime code must not import {target_name}: {importers}"

    def test_zero_hash_coupling_and_deterministic_64_hex_hashes(self):
        """Verify _BUILD_TRANSFORMS closure excludes audit module and hashes are deterministic."""
        import lsms_library as ll
        from lsms_library import _build_registry as reg

        target_mod = "lsms_library._erhs_1994a_horsebeans_audit"
        assert len(reg._BUILD_TRANSFORMS) > 0
        for qn, (fn, _tables) in reg._BUILD_TRANSFORMS.items():
            assert target_mod not in qn
            parts = reg._closure_parts(fn, set())
            assert len(parts) > 0
            assert not any(target_mod in p for p in parts), f"Build closure reaches {target_mod}: {qn}"

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c1 = ll.Country("EthiopiaRHS", preload_panel_ids=False)
            c2 = ll.Country("EthiopiaRHS", preload_panel_ids=False)

        assert len(c1.waves) == 8
        assert "crop_production" in c1.data_scheme
        for table in sorted(c1.data_scheme):
            h1 = c1._table_cache_hash(table, c1.waves)
            h2 = c2._table_cache_hash(table, c2.waves)
            assert _HEX64.match(h1) and h1 == h2
            for wave in c1.waves:
                w1 = c1[wave]._input_hash(table)
                w2 = c2[wave]._input_hash(table)
                assert _HEX64.match(w1) and w1 == w2


@pytest.mark.requires_s3
class TestHeldDataGH1882ERHS1994a:
    @pytest.fixture(scope="class")
    def results(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return audit.run_full_audit()

    def test_dvc_inventory_and_archive_availability_status(self, results):
        inv = results["dvc_inventory"]
        assert "_dataverse_archive.dvc" in set(inv["rel_dvc"])
        w94a = inv[inv["scope"] == "1994a"]
        assert set(w94a["rel_dvc"]) >= {
            "1994a/Data/area_output_94.tab.dvc",
            "1994a/Data/land1all.tab.dvc",
            "1994a/Data/demo123.dta.dvc",
            "1994a/Data/food1.dta.dvc",
            "1994a/Documentation/Codepridp1item1234.SPS.dvc",
            "1994a/Documentation/Codepridc1item1234.SPS.dvc",
            "1994a/Documentation/Codeunit1.SPS.dvc",
            "1994a/Documentation/Codeunit1unit1234.SPS.dvc",
        }

        # Country-root _dataverse_archive.dvc metadata; the raw harvest file inside it is not read here
        arch = results["archive_status"]
        assert arch["dvc_exists"] is True
        assert arch["archive_md5"] == "109ab1bf475b0ae025e3ebbb5fdf83e3.dir"
        assert arch["nfiles"] == 251

    def test_1994a_household_join_rates_and_key_identity(self, results):
        joins = results["joins"]
        assert joins["ao94_vs_demo"]["n_left"] == 1477
        assert joins["ao94_vs_demo"]["n_right"] == 1480
        assert joins["ao94_vs_demo"]["n_overlap"] == 1477
        assert joins["ao94_vs_demo"]["n_left_only"] == 0
        assert joins["ao94_vs_demo"]["n_right_only"] == 3

        assert joins["land1_vs_demo"]["n_left"] == 1477
        assert joins["land1_vs_demo"]["n_overlap"] == 1477
        assert joins["land1_vs_ao94"]["n_overlap"] == 1477
        assert joins["land1_vs_ao94"]["n_left_only"] == 0
        assert joins["land1_vs_ao94"]["n_right_only"] == 0

        assert joins["food1_vs_demo"]["n_left"] == 1473
        assert joins["food1_vs_demo"]["n_overlap"] == 1473

        kid = results["ao94_key_identity"]
        assert kid["n_rows"] == 1477
        assert kid["hhid_equals_q5"] is True
        assert kid["q1c_equals_paid"] is True
        assert kid["n_null"] == kid["n_duplicate_keys"] == 0
        assert kid["merge_counts"] == {3: 1306, 1: 171}

    def test_exact_land1all_slots1_4_reconciliation_and_belg_only_production(self, results):
        rec = results["land_reconciliation"].set_index("stub")
        assert int(rec["served_rows"].sum()) == 3404
        assert int(rec["ao_ha_nn"].sum()) == 3230
        assert int(rec["exact_ha_match_slots1_4"].sum()) == 3230
        assert int(rec["only_in_ao_vs_slots1_4"].sum()) == 0
        assert float(rec["max_ha_abs_diff_slots1_4"].max()) < 1e-12
        # Only 1 cell in slots 1-4 is absent from ao94 (Coffee q21_1=NaN, area_ha=0.0)
        assert int(rec["only_in_slots1_4_vs_ao"].sum()) == 1
        assert int(rec.loc["coff", "only_in_slots1_4_vs_ao"]) == 1
        # Slots 5-6 carry 7 HH-crop cells excluded from *ha94
        assert int(rec["land_slots5_6_hhs"].sum()) == 7
        # All 112 Belg-only (q21_2 == 2) HH-crop cells are included in *ha94
        assert int(rec["belg_only_hhs"].sum()) == 112
        assert int(rec["belg_only_in_ao_ha"].sum()) == 112
        # Maize: 69 Belg-only households in maizha94, one with a (zero) maizprd94
        assert int(rec.loc["maiz", "belg_only_hhs"]) == 69
        assert int(rec.loc["maiz", "belg_only_in_ao_ha"]) == 69
        assert int(rec.loc["maiz", "belg_only_prd_nn"]) == 1
        assert int(rec.loc["maiz", "belg_only_prd_pos"]) == 0
        # Other crops do have Belg-only households with production recorded.
        assert rec["belg_only_prd_nn"].drop("maiz").sum() == 14
        assert int(rec.loc["maiz", "meher_hhs"]) == 482
        assert int(rec.loc["maiz", "meher_prd_nn"]) == 299
        assert int(rec.loc["maiz", "meher_prd_pos"]) == 260
        # Belg overflow slots (q21_8m..u) are never the only source of a *ha94 cell; 103 of 174 prd-only cells list the crop there
        assert int(rec["belg_overflow_only_in_ao_ha"].sum()) == 0
        assert int(rec["prd_only_in_belg_overflow"].sum()) == 103
        assert int(rec["ao_prd_only"].sum()) == 174
        assert int(rec.loc["wht", "ao_prd_only"]) == 30
        assert int(rec.loc["wht", "prd_only_in_belg_overflow"]) == 20
        assert int(rec.loc["wtef", "ao_prd_only"]) == 68
        assert int(rec.loc["wtef", "prd_only_in_belg_overflow"]) == 59

    def test_one_belg_slot_holds_a_fraction(self):
        from lsms_library import local_tools
        from lsms_library.paths import countries_root

        land = local_tools.get_dataframe(
            countries_root() / "EthiopiaRHS" / "1994a" / "Data" / "land1all.tab",
            convert_categoricals=False, missing_codes=False,
        )
        slots = audit.collect_land_crop_entries(
            land, audit.LAND1_SLOTS_1_4 + audit.LAND1_SLOTS_5_6 + audit.LAND1_BELG_OVERFLOW_SLOTS
        )
        odd = slots[slots["crop_code"] % 1 != 0]
        assert odd["crop_code"].tolist() == [0.5] and odd["area_ha"].tolist() == [3.75]

    def test_horse_beans_pulses_listing_food_crosscheck_and_sps_recodes(self, results):
        lp = results["land_pulses"].set_index("crop_code")
        # Code 9 (Beans) is listed by 291 HHs in main slots (294 union), 89.86 ha across 11 PAs
        assert int(lp.loc[9, "main_plot_rows"]) == 334
        assert int(lp.loc[9, "main_hhs"]) == 291
        assert int(lp.loc[9, "union_hhs"]) == 294
        assert lp.loc[9, "main_sum_ha"] == pytest.approx(89.86, abs=0.02)
        assert int(lp.loc[9, "n_villages"]) == 11
        # Code 13 (Pulses): 53 rows, 47 HHs, 8.98 ha
        assert int(lp.loc[13, "main_plot_rows"]) == 53
        assert int(lp.loc[13, "main_hhs"]) == 47
        assert lp.loc[13, "main_sum_ha"] == pytest.approx(8.98, abs=0.02)
        # Other pulses present in land1all
        assert int(lp.loc[24, "main_hhs"]) == 88   # Haricot Bean (Boloke)
        assert int(lp.loc[31, "main_hhs"]) == 73   # Chick peas
        assert int(lp.loc[32, "main_hhs"]) == 67   # Cow peas
        assert int(lp.loc[14, "main_hhs"]) == 53   # Lentils
        assert int(lp.loc[60, "main_hhs"]) == 35   # Guaya (Vetch)

        # Cross-check with food1.dta own-produced Horse Beans (code 122)
        cross = results["food_vs_land_horsebeans"]
        assert cross["food_hb_own_prod_hhs"] == 161
        assert cross["overlap_hb_with_beans9"] == 116
        assert cross["overlap_hb_with_beans9_or_pulses13"] == 120
        assert cross["share_hb_own_prod_planting_beans9"] == pytest.approx(116 / 161, abs=1e-4)

        # Held .SPS recode dictionaries
        sps = results["sps_recodes"]
        assert sps["Codepridp1item1234.SPS"][13] == 9
        assert sps["Codepridp1item1234.SPS"][24] == 52
        assert sps["Codepridp1item1234.SPS"][31] == 40
        assert sps["Codepridp1item1234.SPS"][32] == 41
        assert sps["Codepridp1item1234.SPS"][60] == 47
        assert sps["Codepridp1item1234.SPS"][64] == 44
        assert sps["Codepridc1item1234.SPS"][122] == 9
        assert sps["Codepridc1item1234.SPS"][129] == 52

    def test_stata_file_labels_and_served_crop_production_unchanged(self, results):
        import lsms_library as ll

        labels = results["stata_file_labels"]
        assert labels["1994a/Data/area_output_94.tab"] == (
            "Area in hectars for selected meher crops in round 1, 1994"
        )
        assert "Meher" in (labels["1994b/Data/area_output_r2r3rev.tab"] or "")
        assert "Meher" in (labels["2009/Data/erhs7_meher_area_output_cereals_2009.tab"] or "")

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            cp = ll.Country("EthiopiaRHS", preload_panel_ids=False)["1994a"].grab_data(
                "crop_production"
            )
        assert len(cp) == 3404
        assert set(cp.index.get_level_values("j").unique()) == {
            name for _, _, name in audit.SERVED_9_CROPS
        }
        assert "Horse Beans" not in set(cp.index.get_level_values("j").unique())
