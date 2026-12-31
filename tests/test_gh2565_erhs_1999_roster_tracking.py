"""Tests for EthiopiaRHS 1999 ``roster.tab`` forensic audit (GH #2565).

Two tiers:
  1. Offline synthetic unit tests + structural build-closure/cache-hash
     isolation tests (always run, zero external data, zero real household IDs,
     zero hardcoded 64-char hex hashes).
  2. Held-data L1 verification (``@pytest.mark.requires_s3``): pins exact
     aggregate counts on ``1999/Data/roster.tab`` (10,788 rows, 1,475 HH, 18
     PAs, 149 columns), exact 8-field identity with ``1997/Data/age_sex_r4.dta``,
     formatted-ID divergence, ``age4``/``reltn3``/``status``/``activity``/``pid``
     provenance, held ``1999/Data/*`` inventory, Round 5 aggregate overlap in
     ``2004/Data/``, and wave-scoped served ``1997`` vs ``1999`` equivalence.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _erhs_1999_roster_audit as era
from lsms_library.country import Wave
from lsms_library.transformations import roster_to_characteristics


_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _synthetic_tracking_and_reference() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build synthetic multi-round ERHS tracking, reference, and demo4 frames (zero real IDs)."""
    ref = pd.DataFrame(
        [
            dict(q1a=1.0, q1b=1.0, q1c=1.0, q1d=101.0, pid=1.0, sex=1.0, age4=42.0, reltn4=1.0),
            dict(q1a=1.0, q1b=1.0, q1c=1.0, q1d=101.0, pid=2.0, sex=2.0, age4=38.0, reltn4=2.0),
            dict(q1a=1.0, q1b=1.0, q1c=1.0, q1d=101.0, pid=3.0, sex=1.0, age4=1.0, reltn4=3.0),
            dict(q1a=np.nan, q1b=2.0, q1c=2.0, q1d=202.0, pid=1.0, sex=1.0, age4=55.0, reltn4=-9.0),
            dict(q1a=2.0, q1b=2.0, q1c=2.0, q1d=202.0, pid=2.0, sex=np.nan, age4=25.0, reltn4=np.nan),
        ]
    )
    track = ref.copy()
    track["hh"] = (
        track["q1c"].astype(int).astype(str)
        + "."
        + track["q1d"].astype(int).astype(str)
        + "."
    )
    track["id"] = (
        track["q1b"].astype(int).astype(str)
        + "."
        + track["q1c"].astype(int).astype(str)
        + "."
        + track["q1d"].astype(int).astype(str)
        + "."
        + track["pid"].astype(int).astype(str)
    )
    track["reltn3"] = [1.0, 2.0, np.nan, 1.0, 3.0]
    track["status"] = [1.0, 4.0, 2.0, 3.0, np.nan]
    track["activity"] = [10.0, 11.0, 51.0, 10.0, np.nan]
    track["q11b_4"] = [np.nan, np.nan, 1.0, np.nan, np.nan]
    track["q11b_5"] = [np.nan, np.nan, 1.0, np.nan, np.nan]
    track["q11b_6"] = [np.nan, np.nan, 1.0, np.nan, np.nan]
    track["q11b_7"] = [np.nan, np.nan, 51.0, np.nan, np.nan]
    track["sexj"] = ["Male", "Female", "Male", "Male", "."]
    track["activit1"] = ["Farmer", "Domestic", "Child", "Farmer", "."]

    demo4 = pd.DataFrame(
        [
            dict(q1c=1.0, q1d=101.0, q11b_4=1.0, q11b_5=1.0, q11b_6=1.0, q11b_7=51.0),
            dict(q1c=2.0, q1d=202.0, q11b_4=2.0, q11b_5=5.0, q11b_6=1.0, q11b_7=50.0),
        ]
    )
    return track, ref, demo4


class TestTrackingEquivalenceAndDivergenceSynthetic:
    def test_exact_match_and_mismatch_sensitivity(self):
        track, ref, _ = _synthetic_tracking_and_reference()

        res = era.compare_tracking_to_reference(track, ref)
        assert res["row_count_equal"] is True
        assert res["all_shared_exact_match"] is True
        assert res["key_order_identical"] is True
        assert res["n_hh_tracking"] == 2
        assert res["n_hh_reference"] == 2
        assert res["n_hh_overlap"] == 2
        assert res["n_persons_overlap"] == 5

        # Value change breaks exact match on that column only.
        track_val = track.copy()
        track_val.loc[0, "age4"] = 44.0
        res_val = era.compare_tracking_to_reference(track_val, ref)
        assert res_val["all_shared_exact_match"] is False
        chk = res_val["column_checks"].set_index("column")
        assert bool(chk.loc["age4", "exact_match"]) is False
        assert bool(chk.loc["sex", "exact_match"]) is True

        # NaN-position shift breaks na_mask_equal even when non-null count matches.
        track_na = track.copy()
        track_na.loc[0, "q1a"] = np.nan
        track_na.loc[3, "q1a"] = 1.0
        res_na = era.compare_tracking_to_reference(track_na, ref)
        assert res_na["all_shared_exact_match"] is False
        assert bool(res_na["column_checks"].set_index("column").loc["q1a", "na_mask_equal"]) is False

        # Row permutation breaks positional key_order_identical while preserving set overlap.
        track_perm = track.iloc[::-1].reset_index(drop=True)
        res_perm = era.compare_tracking_to_reference(track_perm, ref)
        assert res_perm["key_order_identical"] is False
        assert res_perm["all_shared_exact_match"] is False
        assert res_perm["n_persons_overlap"] == 5

    def test_formatted_id_divergence_vs_source_key_alignment(self):
        track, ref, _ = _synthetic_tracking_and_reference()
        div = era.diagnose_formatted_id_divergence(track, ref)
        assert div["n_hh_source_key_overlap"] == 2
        assert div["n_hh_formatted_i_overlap"] == 0
        assert div["all_hh_match_pa_dot_q1d_dot"] is True
        assert div["all_id_match_woreda_pa_q1d_pid"] is True
        assert div["one_to_one_q1d_and_hh"] is True
        assert div["hh_format_patterns"] == {"D.D.": 5}

        # When search_col carries plain q1d instead of "{q1c}.{q1d}.", formatted overlap recovers.
        track_plain = track.copy()
        track_plain["hh"] = track_plain["q1d"]
        div_plain = era.diagnose_formatted_id_divergence(track_plain, ref)
        assert div_plain["n_hh_formatted_i_overlap"] == 2
        assert div_plain["all_hh_match_pa_dot_q1d_dot"] is False

    def test_column_round_classification_and_round5_detection(self):
        cols = [
            "rnd123",
            "q1c",
            "age4",
            "reltn3",
            "activity",
            "q11a_3a",
            "q11_1b",
            "q11_42",
            "q11_43",
            "hhs1",
            "oscar",
            "q1cj",
            "activit1",
            "hhnumber",
            "age5",
            "reltn5",
        ]
        cls = era.classify_roster_columns(
            cols,
            demo4_columns=["q1c", "q11a_3a"],
            demo123_columns=["q1c", "q11_1b", "q11_42", "q11_43", "hhs1"],
        ).set_index("column")

        assert cls.loc["rnd123", "block"] == "cohort_flags"
        assert cls.loc["age4", "block"] == "compiled_r3_r4_demographics"
        assert cls.loc["q11a_3a", "round_affiliation"] == "R4"
        assert cls.loc["q11_1b", "round_affiliation"] == "R1"
        assert cls.loc["q11_42", "round_affiliation"] == "R2"
        assert cls.loc["q11_43", "round_affiliation"] == "R3"
        assert cls.loc["hhs1", "block"] == "r1_r3_hh_sizes_and_aeu"
        assert cls.loc["oscar", "block"] == "merge_markers"
        assert cls.loc["q1cj", "block"] == "formatted_label_twins"
        assert cls.loc["q1cj", "twin_base"] == "q1c"
        assert cls.loc["activit1", "block"] == "formatted_label_twins"
        assert cls.loc["activit1", "twin_base"] == "activity"
        assert bool(cls.loc["age4", "is_round5_field"]) is False
        assert bool(cls.loc["hhnumber", "is_round5_field"]) is True
        assert bool(cls.loc["age5", "is_round5_field"]) is True
        assert bool(cls.loc["reltn5", "is_round5_field"]) is True

    def test_round_provenance_and_r5_aggregate_overlap_synthetic(self):
        track, _, demo4 = _synthetic_tracking_and_reference()
        prov = era.audit_roster_round_provenance(track, demo4_df=demo4)
        assert prov["reltn3_non_null"] == 4
        assert prov["reltn3_null"] == 1
        assert prov["reltn4_non_null"] == 4
        assert prov["reltn4_minus9_count"] == 1
        assert prov["reltn3_reltn4_disagree"] == 1
        assert prov["status_r4_present_count"] == 2
        assert prov["status_r4_deceased_count"] == 1
        assert prov["status_r4_left_count"] == 1
        assert prov["status_null"] == 1
        assert prov["pid_max"] == 3
        assert prov["pid_ge_71_count"] == 0
        assert prov["activity_single_digit_count"] == 0
        assert prov["n_twin_columns"] == 2
        assert prov["n_twin_dot_missing_exact"] == 2
        assert prov["demo4_q11b_matched"] == 1
        assert prov["demo4_q11b_tracking_rows"] == 1
        assert prov["demo4_q11b_demo4_rows"] == 2

        cons = pd.DataFrame(
            [
                dict(paid=1, hhid=101, cons1=10.0, cons2=11.0, cons3=12.0, cons4=13.0, cons5=14.0, cons6=15.0, hhsize4=2.0, hhsize5=4.0),
                dict(paid=2, hhid=202, cons1=20.0, cons2=21.0, cons3=22.0, cons4=23.0, cons5=np.nan, cons6=np.nan, hhsize4=1.0, hhsize5=np.nan),
                dict(paid=3, hhid=303, cons1=np.nan, cons2=np.nan, cons3=np.nan, cons4=np.nan, cons5=30.0, cons6=35.0, hhsize4=np.nan, hhsize5=5.0),
            ]
        )
        liv = pd.DataFrame(
            [
                dict(paid=1, hhid=101, livval5=500.0),
                dict(paid=3, hhid=303, livval5=700.0),
                dict(paid=5, hhid=505, livval5=900.0),
            ]
        )
        ov = era.audit_r5_aggregate_overlap(track, cons, liv)
        assert ov["n_hh_cons4"] == 2
        assert ov["n_hh_cons4_in_roster"] == 2
        assert ov["n_hh_cons4_only_in_agg"] == 0
        assert ov["n_hh_cons5"] == 2
        assert ov["n_hh_cons5_in_roster"] == 1
        assert ov["n_hh_cons5_only_in_agg"] == 1
        assert ov["n_hh_roster_not_in_cons5"] == 1
        assert ov["n_hh_r5_agg_union"] == 3
        assert ov["n_hh_r5_agg_union_not_in_roster"] == 2
        assert ov["cons5_only_round_presence"]["cons4_non_null"] == 0
        assert ov["cons5_only_round_presence"]["cons6_non_null"] == 1
        assert ov["hhsize_checks"]["hhsize4_vs_ros_status125"]["n_exact_match"] == 1


class TestBuildClosureAndCacheHashIsolation:
    def test_audit_module_not_imported_by_package_or_builders(self):
        pkg_root = Path(ll.__file__).resolve().parent
        audit_file = Path(era.__file__).resolve()
        offenders: list[str] = []
        for py_file in sorted(pkg_root.rglob("*.py")):
            if py_file.resolve() == audit_file:
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_erhs_1999_roster_audit" in alias.name:
                            offenders.append(str(py_file.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_erhs_1999_roster_audit" in mod or any(
                        a.name == "_erhs_1999_roster_audit" for a in node.names
                    ):
                        offenders.append(str(py_file.relative_to(pkg_root)))
        assert offenders == []

    def test_audit_module_not_in_build_transforms_registry(self):
        for entry in _build_registry._BUILD_TRANSFORMS.values():
            text = repr(entry)
            assert "_erhs_1999_roster_audit" not in text

    def test_ethiopiarhs_cache_hashes_are_deterministic_64_hex(self):
        country = ll.Country("EthiopiaRHS", preload_panel_ids=False)
        for wave_name in ("1997", "1999"):
            wave = Wave(wave_name, wave_name, country)
            for table in ("household_roster", "sample", "cluster_features"):
                h1 = wave._input_hash(table)
                h2 = wave._input_hash(table)
                assert _HEX64_RE.match(h1), (wave_name, table, h1)
                assert h1 == h2

        for table in ("household_roster", "sample", "cluster_features", "livestock", "income"):
            h1 = country._table_cache_hash(table, country.waves)
            h2 = country._table_cache_hash(table, country.waves)
            assert _HEX64_RE.match(h1), (table, h1)
            assert h1 == h2


@pytest.mark.requires_s3
class TestEthiopiaRHS1999HeldRosterAudit:
    def test_exact_149_col_classification_and_8_field_age_sex_r4_identity(self):
        audit = era.audit_erhs_1999_roster()

        ref_cmp = audit["reference_comparison"]
        assert ref_cmp["n_rows_tracking"] == 10788
        assert ref_cmp["n_rows_reference"] == 10788
        assert ref_cmp["n_cols_tracking"] == 149
        assert ref_cmp["n_cols_reference"] == 8
        assert ref_cmp["n_hh_tracking"] == 1475
        assert ref_cmp["n_hh_reference"] == 1475
        assert ref_cmp["n_hh_overlap"] == 1475
        assert ref_cmp["n_persons_overlap"] == 10788
        assert ref_cmp["n_pa_tracking"] == 18
        assert ref_cmp["n_pa_reference"] == 18
        assert ref_cmp["key_order_identical"] is True
        assert ref_cmp["all_shared_exact_match"] is True
        assert ref_cmp["column_checks"]["exact_match"].all()

        cls = audit["column_classification"]
        assert len(cls) == 149
        assert int(cls["is_round5_field"].sum()) == 0
        assert int((cls["block"] == "unclassified").sum()) == 0
        assert int(cls["in_age_sex_r4"].sum()) == 8
        assert int(cls["in_demo4"].sum()) == 28
        assert int(cls["in_demo123"].sum()) == 46
        block_counts = cls["block"].value_counts().to_dict()
        assert block_counts == {
            "formatted_label_twins": 59,
            "r4_demo4_questionnaire": 24,
            "r1_demo123_questionnaire": 13,
            "r2_demo123_questionnaire": 12,
            "r3_demo123_questionnaire": 12,
            "identifiers_and_ctrl_f_strings": 7,
            "compiled_r3_r4_demographics": 6,
            "r1_r3_presence_and_ages": 6,
            "r1_r3_hh_sizes_and_aeu": 6,
            "cohort_flags": 2,
            "merge_markers": 2,
        }

        div = audit["id_divergence"]
        assert div["n_hh_source_key_overlap"] == 1475
        assert div["n_hh_formatted_i_overlap"] == 0
        assert div["all_hh_match_pa_dot_q1d_dot"] is True
        assert div["all_id_match_woreda_pa_q1d_pid"] is True
        assert div["one_to_one_q1d_and_hh"] is True
        assert div["hh_format_patterns"] == {"D.D.": 10788}

    def test_round_provenance_and_r5_aggregate_overlap_held(self):
        audit = era.audit_erhs_1999_roster()

        prov = audit["round_provenance"]
        assert prov["reltn3_non_null"] == 9562
        assert prov["reltn3_null"] == 1226
        assert prov["reltn3_heads"] == 1467
        assert prov["reltn4_non_null"] == 10727
        assert prov["reltn4_null"] == 61
        assert prov["reltn4_heads"] == 1475
        assert prov["reltn4_minus9_count"] == 76
        assert prov["reltn3_reltn4_disagree"] == 319
        assert prov["status_counts"] == {1: 7254, 2: 1121, 3: 336, 4: 1057, 5: 123, 6: 678}
        assert prov["status_null"] == 219
        assert prov["status_r4_present_count"] == 8498
        assert prov["status_r4_deceased_count"] == 1014
        assert prov["status_r4_left_count"] == 1057
        assert prov["pid_min"] == 1
        assert prov["pid_max"] == 58
        assert prov["pid_ge_71_count"] == 0
        assert prov["activity_min"] == 10
        assert prov["activity_max"] == 80
        assert prov["activity_single_digit_count"] == 0
        assert prov["n_twin_columns"] == 59
        assert prov["n_twin_dot_missing_exact"] == 59
        assert prov["demo4_q11b_matched"] == 1107
        assert prov["demo4_q11b_tracking_rows"] == 1108

        ov = audit["r5_aggregate_overlap"]
        assert ov["n_hh_cons4"] == 1411
        assert ov["n_hh_cons4_in_roster"] == 1411
        assert ov["n_hh_cons4_only_in_agg"] == 0
        assert ov["n_hh_cons5"] == 1452
        assert ov["n_hh_cons5_in_roster"] == 1354
        assert ov["n_hh_cons5_only_in_agg"] == 98
        assert ov["n_hh_roster_not_in_cons5"] == 121
        assert ov["n_pa_cons5"] == 18
        assert ov["n_hh_livval5"] == 1452
        assert ov["n_hh_livval5_in_roster"] == 1331
        assert ov["n_hh_livval5_only_in_agg"] == 121
        assert ov["n_hh_r5_agg_union"] == 1477
        assert ov["n_hh_r5_agg_union_not_in_roster"] == 123
        assert ov["cons5_only_round_presence"]["cons4_non_null"] == 0
        assert ov["cons5_only_round_presence"]["cons6_non_null"] == 66
        assert ov["hhsize_checks"]["hhsize4_vs_ros_status125"]["n_exact_match"] == 1163
        assert ov["hhsize_checks"]["hhsize5_vs_ros_status125"]["n_exact_match"] == 474

        inv = audit["inventory_1999"]
        assert len(inv) == 12
        assert int(inv["has_round5_roster_fields"].sum()) == 0
        assert set(inv["filename"]) == {
            "roster.tab",
            "arslvs5.tab",
            "deblvs5.tab",
            "dinklvs5.tab",
            "gamlvs5.tab",
            "harlvs5.tab",
            "sidlvs5.tab",
            "wollvs5.tab",
            "arsinc5.tab",
            "debinc5.tab",
            "dininc5.tab",
            "sidinc5.tab",
        }

    def test_served_1997_and_1999_wave_tables_match_after_key_remap(self):
        country = ll.Country("EthiopiaRHS", preload_panel_ids=False)
        hr97 = Wave("1997", "1997", country).grab_data("household_roster")
        hr99 = Wave("1999", "1999", country).grab_data("household_roster")
        s97 = Wave("1997", "1997", country).grab_data("sample")
        s99 = Wave("1999", "1999", country).grab_data("sample")
        cf97 = Wave("1997", "1997", country).grab_data("cluster_features")
        cf99 = Wave("1999", "1999", country).grab_data("cluster_features")

        assert len(hr97) == len(hr99) == 10788
        assert len(s97) == len(s99) == 1475
        assert len(cf97) == len(cf99) == 18
        assert len(set(s97.index.get_level_values("i")) & set(s99.index.get_level_values("i"))) == 0

        assert hr97["Age"].reset_index(drop=True).equals(hr99["Age"].reset_index(drop=True))
        assert hr97["Sex"].reset_index(drop=True).equals(hr99["Sex"].reset_index(drop=True))
        assert int(hr97["Relationship"].notna().sum()) == 10651
        assert int(hr99["Relationship"].notna().sum()) == 9562

        def _remap_1999_i(idx: pd.Index) -> pd.Index:
            return idx.map(lambda s: s.split("_")[1].rstrip(".").replace(".", "_"))

        s99_aligned = s99.droplevel("t").set_index(_remap_1999_i(s99.index.get_level_values("i")))
        assert s97.droplevel("t").equals(s99_aligned.reindex(s97.droplevel("t").index))
        assert cf97.droplevel("t").equals(cf99.droplevel("t"))

        def _attach_v(hr: pd.DataFrame, smp: pd.DataFrame) -> pd.DataFrame:
            v_map = smp["v"].droplevel("t")
            flat = hr.reset_index()
            flat["v"] = flat["i"].map(v_map)
            return flat.set_index(["t", "i", "v", "pid"])

        hc97 = roster_to_characteristics(_attach_v(hr97, s97))
        hc99 = roster_to_characteristics(_attach_v(hr99, s99))
        hc99_aligned = hc99.droplevel(["t", "v"]).set_index(
            _remap_1999_i(hc99.index.get_level_values("i"))
        )
        assert hc97.shape == hc99.shape == (1475, 15)
        assert hc97.droplevel(["t", "v"]).equals(
            hc99_aligned.reindex(hc97.droplevel(["t", "v"]).index)
        )
