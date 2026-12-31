"""GH #2425: Pre-ruling EHCVM household panel link audit (Benin, Senegal, Côte d'Ivoire, Togo).

Offline unit tests cover within-cluster bipartite member matching, unique-margin vs
ambiguous tie rejection, 1-to-1 collision filtering, departed preloaded member
inclusion, the mismatched-cluster comparison, and that no library module imports
``lsms_library._ehcvm_panel_link_audit``.

Held-data tests (``@pytest.mark.requires_s3``) pin aggregate flagged-pair counts,
served-link agreement rates against another household of the cluster for Benin and
Senegal, within-cluster match counts for Côte d'Ivoire (2018-19 -> 2021-22), and
same-key agreement by flag for Togo (2018 -> 2021-22).
"""
from __future__ import annotations

import ast
import json
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library.paths import countries_root
from lsms_library import _ehcvm_panel_link_audit as audit
from lsms_library._ehcvm_panel_link_audit import (
    MemberRecord,
    audit_cotedivoire_within_cluster_recovery,
    audit_served_country_panel_links,
    audit_togo_panel_linkability,
    mismatched_cluster_match_rate,
    evaluate_served_links,
    extract_members_from_s01,
    match_within_clusters,
    max_bipartite_member_matches,
    person_similarity_weight,
    score_household_pair,
)


def _member(
    pid: int,
    sex: int | None,
    birth_year: int | None,
    *,
    age: float | None = None,
    dob: tuple[int, int, int] | None = None,
    rel: int = 3,
    religion: int = 1,
    ethnicity: int = 10,
    preloaded_status: int | None = None,
    preload_pid: int | None = None,
    preload_sex: int | None = None,
    preload_age: float | None = None,
    preload_rel: int | None = None,
) -> MemberRecord:
    is_nd = dob is not None and (dob[1], dob[2]) not in audit.HEAPED_MONTH_DAYS
    return MemberRecord(
        pid=pid,
        sex=sex,
        birth_year=birth_year,
        age=age,
        dob=dob,
        is_nondefault_dob=is_nd,
        rel=rel,
        religion=religion,
        ethnicity=ethnicity,
        preloaded_status=preloaded_status,
        preload_pid=preload_pid,
        preload_sex=preload_sex,
        preload_age=preload_age,
        preload_rel=preload_rel,
    )


class TestOfflineMemberMatchingAndAuditLogic:
    """Pure offline unit tests using synthetic household rosters."""

    def test_extract_members_handles_age_fallback_heaped_dob_and_departed_rows(self):
        s01 = pd.DataFrame(
            {
                "grappe": [10, 10, 10, 10],
                "menage": [1, 1, 1, 1],
                "membres__id": [1, 2, 3, 4],
                "s01q00aa": [1, 2, 1, None],
                "s01q01": [1, None, 2, 1],
                "s01q02": [1, None, 2, 3],
                "s01q03a": [14, None, 1, 5],
                "s01q03b": [4, None, 1, 7],
                "s01q03c": [1980, None, 9999, 2020],
                "s01q04a": [None, None, 36, 1],
                "s01qpreload_pid": [1, 2, 3, None],
                "s01qpreload_sex": [1, 2, 2, None],
                "s01qpreload_age": [38, 17, 33, None],
                "s01qpreload_relation": [1, 3, 2, None],
            }
        )
        cur = extract_members_from_s01(s01, survey_year=2021, is_followup=True, born_cutoff=2019, include_departed=False)
        assert set(cur) == {(10, 1)}
        # Departed row (pid=2) and 2020 newborn (pid=4) are excluded in current pre-2019 view.
        assert [m.pid for m in cur[(10, 1)]] == [1, 3]
        assert cur[(10, 1)][0].is_nondefault_dob is True
        assert cur[(10, 1)][0].dob == (1980, 4, 14)
        # pid=3 has invalid birth_year 9999 -> falls back to 2021 - 36 = 1985.
        assert cur[(10, 1)][1].birth_year == 1985
        assert cur[(10, 1)][1].is_nondefault_dob is False

        with_dep = extract_members_from_s01(s01, survey_year=2021, is_followup=True, include_departed=True)
        assert [m.pid for m in with_dep[(10, 1)]] == [1, 2, 3, 4]
        dep = with_dep[(10, 1)][1]
        assert dep.preloaded_status == audit.DEPARTED_MEMBER
        assert dep.preload_pid == 2
        assert dep.preload_sex == 2
        assert dep.preload_age == 17.0

    def test_heaped_dob_weighted_below_nondefault_dob(self):
        p18_nd = _member(1, 1, 1982, dob=(1982, 3, 19), rel=1)
        p21_nd = _member(1, 1, 1982, dob=(1982, 3, 19), rel=1)
        p18_heap = _member(1, 1, 1982, dob=(1982, 1, 1), rel=1)
        p21_heap = _member(1, 1, 1982, dob=(1982, 1, 1), rel=1)
        assert person_similarity_weight(p18_nd, p21_nd) > person_similarity_weight(p18_heap, p21_heap)
        # Sex mismatch or >1 year difference gets zero weight.
        assert person_similarity_weight(p18_nd, _member(1, 2, 1982, dob=(1982, 3, 19), rel=1)) == 0.0
        assert person_similarity_weight(p18_nd, _member(1, 1, 1984, rel=1)) == 0.0

    def test_bipartite_within_cluster_recovers_renumbered_households_and_rejects_ambiguous_ties(self):
        # Cluster 100: HH 1 and HH 2 swapped/renumbered in 2021 (2021-1 is 2018-2, 2021-2 is 2018-1).
        # Cluster 200: two identical baseline households -> exact tie must be rejected!
        # Cluster 300: two 2021 households both match 2018-1 -> 1-to-1 collision drops both!
        m18 = {
            (100, 1): [
                _member(1, 1, 1975, dob=(1975, 4, 12), rel=1),
                _member(2, 2, 1980, dob=(1980, 9, 23), rel=2),
                _member(3, 1, 2006, dob=(2006, 2, 11), rel=3),
            ],
            (100, 2): [
                _member(1, 2, 1968, dob=(1968, 11, 7), rel=1),
                _member(2, 1, 1997, dob=(1997, 8, 19), rel=3),
            ],
            (200, 1): [
                _member(1, 1, 1984, dob=(1984, 5, 14), rel=1),
                _member(2, 2, 1989, dob=(1989, 10, 3), rel=2),
            ],
            (200, 2): [
                _member(1, 1, 1984, dob=(1984, 5, 14), rel=1),
                _member(2, 2, 1989, dob=(1989, 10, 3), rel=2),
            ],
            (300, 1): [
                _member(1, 1, 1972, dob=(1972, 3, 27), rel=1),
                _member(2, 2, 1977, dob=(1977, 7, 18), rel=2),
            ],
            (300, 2): [
                _member(1, 2, 1995, dob=(1995, 12, 4), rel=1),
            ],
        }
        m21 = {
            # Swapped menage numbers in cluster 100
            (100, 1): [
                _member(1, 2, 1968, dob=(1968, 11, 7), rel=1),
                _member(2, 1, 1997, dob=(1997, 8, 19), rel=3),
            ],
            (100, 2): [
                _member(1, 1, 1975, dob=(1975, 4, 12), rel=1),
                _member(2, 2, 1980, dob=(1980, 9, 23), rel=2),
                _member(3, 1, 2006, dob=(2006, 2, 11), rel=3),
            ],
            # Exact tie in cluster 200
            (200, 1): [
                _member(1, 1, 1984, dob=(1984, 5, 14), rel=1),
                _member(2, 2, 1989, dob=(1989, 10, 3), rel=2),
            ],
            # Collision in cluster 300: both (300, 1) and (300, 2) match baseline (300, 1)
            (300, 1): [
                _member(1, 1, 1972, dob=(1972, 3, 27), rel=1),
                _member(2, 2, 1977, dob=(1977, 7, 18), rel=2),
            ],
            (300, 2): [
                _member(1, 1, 1972, dob=(1972, 3, 27), rel=1),
                _member(2, 2, 1977, dob=(1977, 7, 18), rel=2),
            ],
        }
        res = match_within_clusters(m18, m21, list(m21), tier="ultra", enforce_one_to_one=True)
        assert res["n_evaluated"] == 5
        assert res["n_exact_score_ties"] == 1
        assert res["n_raw_matched"] == 4  # cluster 100 (2) + cluster 300 (2); cluster 200 tie rejected
        assert res["n_collisions_dropped"] == 2
        assert res["n_unique_matched"] == 2
        assert res["n_same_menage"] == 0
        assert res["n_different_menage"] == 2
        matched_pairs = {(r["g21"], r["m21"]): (r["g18"], r["m18"]) for r in res["_matches"]}
        assert matched_pairs == {(100, 1): (100, 2), (100, 2): (100, 1)}

        # Without 1-to-1 enforcement, the two colliding cluster-300 matches stay in raw output.
        res_no_1to1 = match_within_clusters(m18, m21, list(m21), tier="ultra", enforce_one_to_one=False)
        assert res_no_1to1["n_unique_matched"] == 4
        assert res_no_1to1["n_collisions_dropped"] == 0

    def test_departed_preload_members_and_departed_head_counted_fairly(self):
        # Cluster 10: 2 households; in (10, 1), the 2018 head (pid=1) departed in 2021 (s01q00aa=2)
        # while the spouse (pid=2) became the new 2021 head (rel=1).
        m18 = {
            (10, 1): [
                _member(1, 1, 1965, age=53.0, rel=1),
                _member(2, 2, 1972, age=46.0, rel=2),
            ],
            (10, 2): [
                _member(1, 2, 1991, age=27.0, rel=1),
                _member(2, 1, 2014, age=4.0, rel=3),
            ],
        }
        m21_all = {
            (10, 1): [
                _member(
                    1,
                    None,
                    None,
                    rel=0,
                    preloaded_status=audit.DEPARTED_MEMBER,
                    preload_pid=1,
                    preload_sex=1,
                    preload_age=53.0,
                    preload_rel=1,
                ),
                _member(2, 2, 1972, age=49.0, rel=1, preloaded_status=audit.STILL_MEMBER, preload_pid=2),
            ],
            (10, 2): [
                _member(1, 2, 1991, age=30.0, rel=1, preloaded_status=audit.STILL_MEMBER, preload_pid=1),
                _member(2, 1, 2014, age=7.0, rel=3, preloaded_status=audit.STILL_MEMBER, preload_pid=2),
            ],
        }
        links = [((10, 1), (10, 1)), ((10, 2), (10, 2))]
        out = evaluate_served_links(links, m18, m21_all, has_preload_demographics=True, seed=7)
        served = out["served"]
        # Current head matches only (10, 2), whereas current-or-departed head matches BOTH households!
        assert served["hh_head_current_match"] == 1
        assert served["hh_head_current_or_departed_match"] == 2
        assert served["preloaded_current_pid_sex_y5"] == 3
        assert served["preloaded_departed_demo_y5"] == 1
        assert served["preloaded_all_demo_y5"] == 4
        assert served["hh_zero_overlap_all_y5"] == 0
        # Chance swaps (10, 1) <-> (10, 2): neither head matches!
        assert out["chance"]["hh_head_current_match"] == 0
        assert out["chance"]["hh_head_current_or_departed_match"] == 0

    def test_departed_members_without_demographics_are_unavailable_not_failures(self):
        # Benin's follow-up file gives a departed member a number and nothing else.
        m18 = {(10, 1): [_member(1, 1, 1965, age=53.0, rel=1)],
               (10, 2): [_member(1, 2, 1991, age=27.0, rel=1)]}
        m21 = {(10, 1): [_member(1, None, None, rel=0,
                                 preloaded_status=audit.DEPARTED_MEMBER, preload_pid=1)],
               (10, 2): [_member(1, 2, 1991, age=30.0, rel=1,
                                 preloaded_status=audit.STILL_MEMBER, preload_pid=1)]}
        links = [(k, k) for k in m18]
        served = evaluate_served_links(links, m18, m21, has_preload_demographics=False)["served"]
        assert served["preloaded_departed_total"] == 1
        assert served["preloaded_departed_pid_in_18"] == 1
        for name in ("preloaded_departed_demo_y5", "preloaded_all_demo_y5",
                     "hh_with_preloaded_all_match_y5", "hh_head_current_or_departed_match",
                     "hh_zero_overlap_all_y5"):
            assert served[name] is None and served[name + "_rate"] is None, name
        assert served["hh_head_current_match"] == 1
        assert served["hh_head_departed_by_number"] == 1

    def test_a_head_alone_passes_the_loose_rule_and_not_the_strict_one(self):
        head_only = score_household_pair(
            [_member(1, 1, 1965, rel=1), _member(2, 2, 1970, rel=2)],
            [_member(1, 1, 1966, rel=1), _member(2, 2, 1999, rel=2)])
        assert (head_only.head_match_1, head_only.within_1_matches) == (1, 1)
        assert audit._same_key_matched(head_only)
        assert not audit._same_key_strict_matched(head_only)

    def test_mismatched_cluster_run_is_deterministic_and_zero_on_distinct_clusters(self):
        m18 = {
            (1, 1): [_member(1, 1, 1960, dob=(1960, 2, 14), rel=1), _member(2, 2, 1965, dob=(1965, 8, 22), rel=2)],
            (2, 1): [_member(1, 2, 1981, dob=(1981, 11, 5), rel=1), _member(2, 1, 2009, dob=(2009, 4, 17), rel=3)],
            (3, 1): [_member(1, 1, 1990, dob=(1990, 7, 29), rel=1), _member(2, 2, 1993, dob=(1993, 3, 9), rel=2)],
        }
        m21 = {k: list(v) for k, v in m18.items()}
        p1 = mismatched_cluster_match_rate(m18, m21, list(m21), n_permutations=4, seed=42, tier="ultra")
        p2 = mismatched_cluster_match_rate(m18, m21, list(m21), n_permutations=4, seed=42, tier="ultra")
        assert p1 == p2
        assert p1["n_evaluated"] == 3
        assert p1["mismatched_match_counts"] == [0, 0, 0, 0]
        assert p1["mean_mismatched_match_rate"] == 0.0

        with pytest.raises(ValueError, match="at least 2 clusters"):
            mismatched_cluster_match_rate({(1, 1): m18[(1, 1)]}, {(1, 1): m21[(1, 1)]}, [(1, 1)])
        with pytest.raises(ValueError, match="n_permutations"):
            mismatched_cluster_match_rate(m18, m21, list(m21), n_permutations=0)

    def test_max_bipartite_and_pair_score_empty_inputs(self):
        assert max_bipartite_member_matches([], []) == 0
        ps = score_household_pair([], [])
        assert ps.score == 0.0
        assert ps.ehcvm_core_pass is False


class TestIsolation:
    """No library module or build closure reaches the audit (static, one tree)."""

    def test_no_package_module_imports_diagnostic_module(self):
        pkg_dir = Path(ll.__file__).resolve().parent
        importers: list[str] = []
        for py_path in sorted(pkg_dir.rglob("*.py")):
            if py_path.name == "_ehcvm_panel_link_audit.py":
                continue
            tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any("_ehcvm_panel_link_audit" in alias.name for alias in node.names):
                        importers.append(str(py_path))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_ehcvm_panel_link_audit" in mod or any(
                        alias.name == "_ehcvm_panel_link_audit" for alias in node.names
                    ):
                        importers.append(str(py_path))
        assert importers == []

    def test_build_transforms_closures_do_not_reference_diagnostic_module(self):
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, f"Empty closure for {name}"
            assert all("_ehcvm_panel_link_audit" not in str(p) for p in parts), f"Leaked into {name}"

    @pytest.mark.parametrize("country", ["Benin", "Senegal", "Togo", "CotedIvoire"])
    def test_cache_hashes_are_deterministic_64_hex(self, country):
        c = ll.Country(country)
        for table in ("sample", "household_roster"):
            h1 = c._table_cache_hash(table, c.waves)
            h2 = c._table_cache_hash(table, c.waves)
            assert h1 == h2
            assert isinstance(h1, str) and len(h1) == 64
            assert all(ch in "0123456789abcdef" for ch in h1)
        for wave in ("2018-19", "2018", "2021-22"):
            if wave in c.waves:
                wh1 = c[wave]._input_hash("sample")
                wh2 = c[wave]._input_hash("sample")
                assert wh1 == wh2
                assert isinstance(wh1, str) and len(wh1) == 64
                assert all(ch in "0123456789abcdef" for ch in wh1)


@pytest.mark.requires_s3
class TestHeldDataFourCountryAudit:
    """Held-data verification pinning aggregate counts and rates (zero real IDs)."""

    def test_item1_benin_served_panel_links_vs_chance(self):
        # Counts include the 45 preloaded-roster links of GH #1738 (was 6,815 links).
        res = audit_served_country_panel_links("Benin", seed=2425)
        assert res["n_households_2018"] == 8012
        assert res["n_households_2021"] == 8032
        assert res["n_links"] == 6860
        assert res["n_same_grappe"] == 6860
        assert res["n_same_grappe_menage"] == 6860
        assert res["n_unlinked_recurring_keys"] == 134
        assert res["has_preload_demographics"] is False

        served = res["served"]
        chance = res["chance"]
        assert served["preloaded_current_total"] == 31059
        assert served["preloaded_departed_total"] == 5851
        assert served["preloaded_departed_pid_in_18_rate"] == 1.0
        assert served["preloaded_current_pid_sex_y1_rate"] > 0.64
        assert served["preloaded_current_pid_sex_y5_rate"] > 0.85
        assert chance["preloaded_current_pid_sex_y5_rate"] < 0.16
        assert served["hh_with_preloaded_current_match_y5_rate"] > 0.94
        assert chance["hh_with_preloaded_current_match_y5_rate"] < 0.42
        assert served["hh_head_current_match"] == 5014
        # 267 more households match only by the departed head's member number.
        assert served["hh_head_departed_by_number"] == 267
        assert served["hh_head_current_or_departed_match"] is None
        assert served["preloaded_departed_demo_y5"] is None
        assert served["hh_head_current_match_rate"] > 0.72
        assert chance["hh_head_current_match_rate"] < 0.18
        assert served["hh_zero_overlap_current_y5"] == 281
        assert served["hh_zero_overlap_current_y5_with_same_pid_sex"] == 273
        assert served["hh_zero_overlap_current_y5_without_same_pid_sex"] == 8
        assert chance["hh_zero_overlap_current_y5_rate"] > 0.25

    def test_item1_senegal_served_panel_links_vs_chance(self):
        res = audit_served_country_panel_links("Senegal", seed=2425)
        assert res["n_households_2018"] == 7156
        assert res["n_households_2021"] == 7120
        assert res["n_links"] == 6366
        assert res["n_same_grappe"] == 6366
        assert res["n_same_grappe_menage"] == 6353
        assert res["n_unlinked_recurring_keys"] == 76
        assert res["has_preload_demographics"] is True

        served = res["served"]
        chance = res["chance"]
        assert served["preloaded_current_total"] == 46494
        assert served["preloaded_departed_total"] == 14837
        assert served["preloaded_current_pid_sex_y5_rate"] > 0.92
        assert served["preloaded_departed_demo_y5_rate"] > 0.99
        assert served["preloaded_all_demo_y5_rate"] > 0.94
        assert chance["preloaded_all_demo_y5_rate"] < 0.10
        assert served["hh_with_preloaded_all_match_y5_rate"] > 0.995
        assert served["hh_head_current_match"] == 5218
        assert served["hh_head_current_or_departed_match"] == 5764
        assert served["hh_head_current_or_departed_match_rate"] > 0.90
        assert chance["hh_head_current_or_departed_match_rate"] < 0.17
        assert served["hh_zero_overlap_current_y5"] == 16
        assert served["hh_zero_overlap_all_y5"] == 7
        assert chance["hh_zero_overlap_all_y5_rate"] > 0.07

    def test_item2_cotedivoire_within_cluster_recovery_and_renumbering(self):
        res = audit_cotedivoire_within_cluster_recovery(n_permutations=3, seed=2425)
        raw = res["raw_linkage_fields"]
        assert raw["s00_2021_total_rows"] == 13693
        assert raw["s00_2021_non_interview_rows"] == 728
        assert raw["s00_2021_interviewed_rows"] == 12965
        assert raw["has_s00q07f1_f2"] is False
        assert raw["has_s01q00aa"] is False
        assert raw["has_s01qpreload_cols"] is False

        assert res["n_grappes_2018"] == 1084
        assert res["n_grappes_2021_interviewed"] == 1081
        assert res["n_shared_grappes"] == 1081
        assert res["n_households_2018"] == 12992
        assert res["n_panel_flagged_interviewed"] == 8854
        assert res["n_panel_flagged_key_in_2018"] == 8397
        assert res["n_panel_flagged_new_key"] == 457
        assert res["n_nonpanel_interviewed"] == 4111
        assert res["n_nonpanel_s00q07d_oui"] == 240

        dob = res["tiers"]["dob_anchor"]
        assert dob["panel_flagged"]["n_unique_matched"] == 3706
        assert dob["panel_flagged"]["n_same_menage"] == 264
        assert dob["panel_flagged"]["n_different_menage"] == 3442
        assert dob["panel_flagged"]["vague_agree_rate"] == 1.0
        assert dob["mismatched_clusters"]["mean_mismatched_match_rate"] < 0.001

        ultra = res["tiers"]["ultra"]
        assert ultra["panel_flagged"]["n_unique_matched"] == 4324
        assert ultra["panel_flagged"]["n_same_menage"] == 323
        assert ultra["panel_flagged"]["n_different_menage"] == 4001
        assert ultra["panel_flagged"]["different_menage_share"] > 0.92
        assert abs(ultra["panel_flagged"]["corr_m21_m18"]) < 0.02
        assert ultra["panel_flagged"]["vague_agree_rate"] == 1.0

        assert ultra["mismatched_clusters"]["mean_mismatched_match_rate"] < 0.0035
        assert ultra["nonpanel_control"]["unique_match_rate"] < 0.01

        high = res["tiers"]["high"]
        assert high["panel_flagged"]["n_unique_matched"] == 4729
        assert high["panel_flagged"]["n_same_menage"] == 358
        assert high["panel_flagged"]["n_different_menage"] == 4371
        assert high["mismatched_clusters"]["mean_mismatched_match_rate"] < 0.007

    def test_item3_togo_panel_linkability_diagnosis(self):
        res = audit_togo_panel_linkability(n_permutations=3, seed=2425)
        # Read the committed crosswalk itself, whether or not Togo has one yet.
        crosswalk = countries_root() / "Togo" / "_" / "panel_ids.json"
        committed = json.loads(crosswalk.read_text()) if crosswalk.exists() else {}
        assert res["currently_serves_panel_ids"] is bool(committed)
        assert res["n_households_2018"] == 6171
        assert res["n_households_2021"] == 6462
        assert res["n_recurring_keys"] == 5441
        assert res["n_panelhh_flagged"] == 4377
        assert res["n_panelhh_recurring_flagged"] == 4366
        assert res["n_pond_panel_eq_1"] == 4044
        assert res["n_s00q07d_eq_1"] == 3938
        assert res["s01q00aa_nonnull_rows"] == 0
        assert res["s01q00d_oublie_rows"] == 17631
        assert res["s01q00d_nouveau_rows"] == 1321

        f_aud = res["s00q07f_audit"]
        assert f_aud["vague1_populated"] == 0
        assert f_aud["vague2_populated"] == 1941
        assert f_aud["differs_from_current_key"] == 55
        assert f_aud["current_key_more_w1_matches"] == 33
        assert f_aud["s00q07f_more_w1_matches"] == 8

        strata = res["strata"]
        assert strata["panelhh_panel_pond1_in18"]["n_households"] == 3935
        assert strata["panelhh_panel_pond2_in18"]["n_households"] == 431
        assert strata["panelhh_nonpanel_pond1_in18"]["n_households"] == 109
        assert strata["panelhh_nonpanel_pond2_in18"]["n_households"] == 966
        assert strata["panelhh_panel_new_key"]["n_households"] == 11
        assert strata["panelhh_nonpanel_new_key"]["n_households"] == 1010

        # Members agree far more often where pond.panel==1 (3,935 and 109) than in the 966;
        # the 431 lie between.
        assert strata["panelhh_panel_pond1_in18"]["same_key_head_match_y5_rate"] > 0.74
        assert strata["panelhh_nonpanel_pond1_in18"]["same_key_head_match_y5_rate"] > 0.70
        assert strata["panelhh_panel_pond2_in18"]["same_key_head_match_y5_rate"] < 0.17
        assert strata["panelhh_panel_pond2_in18"]["same_key_member_matched_rate"] > 0.35
        assert strata["panelhh_nonpanel_pond2_in18"]["same_key_member_matched_rate"] < 0.12
        # Few of the 3,935 match another menage of their cluster.
        assert strata["panelhh_panel_pond1_in18"]["ultra_within_cluster_diff_menage"] <= 10
        assert res["ultra_mismatched_clusters"]["mean_mismatched_match_rate"] < 0.005

        opts = res["wiring_options"]
        assert opts["pond_panel_eq_1"]["n_links"] == 4044
        assert opts["panelhh_recurring_4366"]["n_links"] == 4366
        assert opts["pond_panel_eq_1_plus_strict_matched_431"]["n_links"] == 4161
