"""GH #2425. Synthetic refusal controls and aggregate EHCVM linkage checks.

The held tests compare registered destinations to pre-specified predictions.
No individual evidence belongs in assertions or failure messages.
"""
from __future__ import annotations

import ast
import hashlib
import json
from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from tests._held_checks import private_held_check
from lsms_library import _build_registry
from lsms_library import _ehcvm_panel_link_audit as audit
from lsms_library._ehcvm_panel_link_audit import (
    MemberRecord,
    evaluate_served_links,
    extract_members_from_s01,
    match_within_clusters,
    max_bipartite_member_matches,
    person_similarity_weight,
    score_household_pair,
    validate_registered_panels,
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


def _check(condition):
    """Pass pytest only the truth value, even before the held exception guard."""
    if not condition:
        pytest.fail("Unexpected EHCVM comparison", pytrace=False)


def _fields(names="", **nested):
    return {**dict.fromkeys(names.split(), int), **nested}


def _selection_schema(tier, *, split=False):
    names = "n_candidates n_evaluated n_comparisons n_unevaluable n_unique_matched n_unselected"
    if tier == "ultra":
        names += " n_ambiguous n_below_tier"
    if split:
        names += " n_same_menage n_different_menage"
    return _fields(names, tier=tier, unique_match_rate=float)


def _report_schema():
    """Allow fields only in their reviewed positions, including nested metrics."""
    national = _fields("n_households_2021 n_registered n_unlinked n_candidates n_evaluated "
                       "n_comparisons n_selected_registered n_correct n_false_matches "
                       "n_selected_without_reference")
    pooled = _fields(
        "n_unevaluable n_exact_score_ties n_below_tier n_raw_matched n_collisions_dropped "
        "n_unique_matched n_unselected n_registered_candidates n_registered_outside_pool "
        "n_candidates_without_reference "
        "n_registered_candidates_unselected", **national, precision=float, false_match_share=float,
        registered_candidate_recovery=float, confirmed_share_of_selections=float,
    )
    reports = {"validation": dict(tier="ultra", pooled=pooled, countries=dict.fromkeys(
        ("Benin", "Togo", "Senegal", "Mali", "Niger"), national))}
    waves = ("2018-19", "2021-22")
    for country in ("Benin", "Senegal"):
        arm = _fields("n_links preloaded_current_total preloaded_current_comparable "
                      "preloaded_current_unavailable preloaded_departed_total "
                      "preloaded_departed_comparable preloaded_departed_unavailable "
                      "preloaded_all_demo_denominator")
        metrics = ("preloaded_current_pid_sex_y1 preloaded_all_demo_y5 "
                   "hh_with_preloaded_current_match_y5 hh_head_current_match "
                   "hh_zero_overlap_current_y1 hh_zero_overlap_current_y5")
        metrics += (" hh_with_preloaded_all_match_y5 hh_head_current_or_departed_match"
                    if country == "Senegal" else " preloaded_current_pid_sex_y5")
        for metric in metrics.split():
            arm[metric] = int
            arm[metric + "_rate"] = float
        reports[country] = _fields(
            "n_households_2018 n_households_2021 n_unlinked_recurring_keys n_links "
            "n_same_grappe n_same_grappe_menage seed", country=country, waves=waves,
            has_preload_demographics=bool, served=arm, chance=arm,
        )
    shuffle = _fields("n_permutations seed n_evaluated n_selected", selection_rate=float)
    header = _fields("n_columns", **dict.fromkeys((
        "has_prior_name_hint has_s00q07f1_f2 has_s01qpreload_cols has_s01q00aa "
        "has_s01q00d has_hhid has_membres_id has_numind").split(), bool))
    household = dict(header, complete_components=bool, hhid_is_current_on_complete_rows=bool)
    reports["CotedIvoire"] = _fields(
        "n_cover_rows n_non_interviews n_households_2018 n_households_2021 n_grappes_2018 "
        "n_grappes_2021_interviewed n_shared_grappes n_panel_flagged_interviewed "
        "n_panel_flagged_key_in_2018 n_panel_flagged_new_key n_nonpanel_interviewed "
        "n_s00q07d_oui n_nonpanel_s00q07d_oui", country="CotedIvoire", waves=waves,
        headers=dict(s00_me=header, s01_me=dict(header, s01q00_follows_proxy_indicator=bool),
                     ehcvm_individu=household, ehcvm_menage=household, ehcvm_welfare=household),
        panel_or_prior_interview=_fields("n_candidates n_evaluated n_comparisons selection_percent_rounded"),
        tiers={tier: dict(panel_flagged=_selection_schema(tier, split=True), shuffled_clusters=shuffle)
               for tier in ("dob_anchor", "ehcvm_rule", "ultra", "high")},
    )
    roster = _fields("n_pairs n_evaluated head_within_five no_member_within_two no_member_within_five "
                     "loose_screen strict_screen members_within_one eligible_followup_members")
    reports["Togo"] = _fields(
        "n_served_panel_ids n_households_2018 n_households_2021 n_recurring_keys n_panelhh_flagged "
        "n_panelhh_recurring_flagged n_pond_panel_eq_1 n_s00q07d_eq_1 n_cover_only_recurring "
        "n_weights_only_recurring n_additional_strict_screen s01q00aa_nonnull_rows "
        "s01q00d_oublie_rows s01q00d_nouveau_rows", country="Togo", waves=("2018", "2021-22"),
        currently_serves_panel_ids=bool, weights_rule_matches_register=bool,
        s00q07f_audit=_fields("vague1_populated vague2_populated differs_from_current_key",
                             all_differences_comparable=bool),
        served=roster, chance=roster, recurring_cover=roster,
        recurring_cover_ultra=_selection_schema("ultra"), shuffled_clusters=shuffle,
    )
    return reports


def _assert_aggregate(report, schema=None):
    if schema is None:
        schema = _report_schema()
    _check(type(report) is dict and report.keys() == schema.keys())
    for key, expected in schema.items():
        value = report[key]
        if isinstance(expected, dict):
            _assert_aggregate(value, expected)
        elif isinstance(expected, type):
            _check(type(value) is expected)
        else:
            _check(value == expected)


class TestOfflineMemberMatchingAndAuditLogic:
    """Pure offline unit tests using synthetic household rosters."""

    def test_extract_members_handles_age_fallback_heaped_dob_and_departed_rows(self):
        s01 = pd.DataFrame(
            {
                "grappe": [900001] * 4,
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
        assert set(cur) == {(900001, 1)}
        # Departed row (pid=2) and 2020 newborn (pid=4) are excluded in current through-2019 view.
        assert [m.pid for m in cur[(900001, 1)]] == [1, 3]
        assert cur[(900001, 1)][0].is_nondefault_dob is True
        assert cur[(900001, 1)][0].dob == (1980, 4, 14)
        # pid=3 has invalid birth_year 9999 -> falls back to 2021 - 36 = 1985.
        assert cur[(900001, 1)][1].birth_year == 1985
        assert cur[(900001, 1)][1].is_nondefault_dob is False

        with_dep = extract_members_from_s01(s01, survey_year=2021, is_followup=True, include_departed=True)
        assert [m.pid for m in with_dep[(900001, 1)]] == [1, 2, 3, 4]
        dep = with_dep[(900001, 1)][1]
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

    def test_member_weight_optimization_can_differ_from_maximum_cardinality(self):
        # Two within-year pairings are possible. The exact-date pairing
        # carries more weight and leaves the two other members too far apart.
        common = _member(1, 2, 1980, dob=(1980, 5, 7))
        early = [common, _member(2, 2, 1979)]
        late = [common, _member(2, 2, 1981)]
        assert max_bipartite_member_matches(early, late) == 2
        score = score_household_pair(early, late)
        assert score.within_1_matches == score.nondefault_dob_matches == 1

    def test_bipartite_within_cluster_recovers_renumbered_households_and_rejects_ambiguous_ties(self):
        first = [_member(1, 1, 1975, dob=(1975, 4, 12), rel=1)]
        second = [_member(1, 2, 1980, dob=(1980, 9, 23), rel=1)]
        a, b = (900001, 1), (900001, 2)
        c, d = (900002, 1), (900002, 2)
        e, f = (900003, 1), (900003, 2)
        # Swapped numbers, identical baseline candidates, then competing claims.
        m18 = {a: first, b: second, c: first, d: first, e: first, f: second}
        m21 = {a: second, b: first, c: first, e: first, f: first}
        res = match_within_clusters(m18, m21, m21)
        _assert_aggregate(res, _selection_schema("ultra"))
        assert set(res) == {
            "tier", "n_candidates", "n_evaluated", "n_comparisons", "n_unevaluable",
            "n_ambiguous", "n_below_tier", "n_unique_matched", "n_unselected", "unique_match_rate",
        }
        assert res["n_evaluated"] == 5
        assert res["n_ambiguous"] == 3
        assert res["n_unique_matched"] == 2
        assert res["n_unselected"] == 3
        best = audit._compute_best_cluster_candidates(m18, m21, m21)
        selected, counts = audit._select(best, "ultra")
        assert counts["n_exact_score_ties"] == 1
        assert counts["n_raw_matched"] == 4
        assert counts["n_collisions_dropped"] == 2
        assert selected == {a: b, b: a}
        with pytest.raises(ValueError, match="collisions"):
            match_within_clusters(m18, m21, list(m21), enforce_one_to_one=False)

    def test_departed_preload_members_and_departed_head_counted_fairly(self):
        # The first head departed. The spouse became the new head.
        m18 = {
            (900001, 1): [
                _member(1, 1, 1965, age=53.0, rel=1),
                _member(2, 2, 1972, age=46.0, rel=2),
            ],
            (900001, 2): [
                _member(1, 2, 1991, age=27.0, rel=1),
                _member(2, 1, 2014, age=4.0, rel=3),
            ],
        }
        m21_all = {
            (900001, 1): [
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
            (900001, 2): [
                _member(1, 2, 1991, age=30.0, rel=1, preloaded_status=audit.STILL_MEMBER, preload_pid=1),
                _member(2, 1, 2014, age=7.0, rel=3, preloaded_status=audit.STILL_MEMBER, preload_pid=2),
            ],
        }
        links = [((900001, 1), (900001, 1)), ((900001, 2), (900001, 2))]
        out = evaluate_served_links(links, m18, m21_all, has_preload_demographics=True, seed=7)
        served = out["served"]
        # Current head matches only the second. The preloaded head covers the first.
        assert served["hh_head_current_match"] == 1
        assert served["hh_head_current_or_departed_match"] == 2
        assert served["preloaded_current_pid_sex_y1"] == 3
        assert served["preloaded_departed_comparable"] == 1
        assert served["preloaded_all_demo_y5"] == 4
        assert served["preloaded_all_demo_y5_rate"] == 1
        assert "preloaded_departed_demo_y5" not in served
        assert "preloaded_current_pid_sex_y5" not in served
        # The control swaps the two households.
        assert out["chance"]["hh_head_current_match"] == 0
        assert out["chance"]["hh_head_current_or_departed_match"] == 0

    def test_shuffled_selection_is_deterministic_and_zero_on_distinct_clusters(self):
        m18 = {
            (900001, 1): [_member(1, 1, 1960, dob=(1960, 2, 14), rel=1), _member(2, 2, 1965, dob=(1965, 8, 22), rel=2)],
            (900002, 1): [_member(1, 2, 1981, dob=(1981, 11, 5), rel=1), _member(2, 1, 2009, dob=(2009, 4, 17), rel=3)],
            (900003, 1): [_member(1, 1, 1990, dob=(1990, 7, 29), rel=1), _member(2, 2, 1993, dob=(1993, 3, 9), rel=2)],
        }
        m21 = {k: list(v) for k, v in m18.items()}
        p1 = audit._permutation_selection(m18, m21, list(m21), n_permutations=4, seed=42)["ultra"]
        p2 = audit._permutation_selection(m18, m21, list(m21), n_permutations=4, seed=42)["ultra"]
        assert p1 == p2
        assert p1["n_evaluated"] == 12
        assert p1["n_selected"] == 0
        assert p1["selection_rate"] == 0.0

        with pytest.raises(ValueError, match="at least 2 clusters"):
            audit._permutation_selection({(900001, 1): m18[(900001, 1)]}, {(900001, 1): m21[(900001, 1)]}, [(900001, 1)])
        with pytest.raises(ValueError, match="n_permutations"):
            audit._permutation_selection(m18, m21, list(m21), n_permutations=0)

    def test_max_bipartite_and_pair_score_empty_inputs(self):
        assert max_bipartite_member_matches([], []) == 0
        ps = score_household_pair([], [])
        assert ps.score == 0.0
        assert ps.ehcvm_core_pass is False


class TestZeroHashCouplingAndIsolation:
    """Check static isolation and determinism. Base comparison is separate."""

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

    @pytest.mark.parametrize("country", ["Benin", "Senegal", "Togo", "CotedIvoire", "Mali", "Niger"])
    @private_held_check
    def test_cache_hashes_are_deterministic_64_hex(self, country):
        c = ll.Country(country)
        for table in ("sample", "household_roster"):
            h1 = c._table_cache_hash(table, c.waves)
            h2 = c._table_cache_hash(table, c.waves)
            _check(h1 == h2)
            _check(isinstance(h1, str) and len(h1) == 64)
            _check(all(ch in "0123456789abcdef" for ch in h1))
        for wave in ("2018-19", "2018", "2021-22"):
            if wave in c.waves:
                wh1 = c[wave]._input_hash("sample")
                wh2 = c[wave]._input_hash("sample")
                _check(wh1 == wh2)
                _check(isinstance(wh1, str) and len(wh1) == 64)
                _check(all(ch in "0123456789abcdef" for ch in wh1))


class TestScreenAndReferenceControls:
    @pytest.mark.parametrize("code", [8, 9, 10])
    def test_equal_raw_relationship_can_cross_the_fixed_cutoff(self, code):
        # Equal raw codes can mean different roles. Conversely, the same
        # role can have a new code. The frozen rule compares the numbers.
        first = _member(1, 1, 1980, dob=(1980, 4, 15), rel=code, religion=1)
        other = replace(first, rel=code + 1, religion=2)
        before = score_household_pair([first], [other])
        after = score_household_pair([first], [replace(other, rel=code)])
        assert (before.score, after.score) == (6.25, 6.55)
        assert not audit._passes_match_tier(before, before.score, 1, tier="ultra")
        assert audit._passes_match_tier(after, after.score, 1, tier="ultra")
        assert after.head_match_1 == after.spouse_match_1 == after.child_match_1 == 0
        assert person_similarity_weight(first, replace(other, ethnicity=11)) == 6

    def test_frozen_anchor_checks_component_ranges_only(self):
        frame = pd.DataFrame([dict(grappe=900001, menage=1, s01q00a=1, s01q01=1, s01q02=1,
                                   s01q03a=31, s01q03b=2, s01q03c=1980)])
        group = next(iter(extract_members_from_s01(frame, survey_year=2018).values()))
        assert score_household_pair(group, group).nondefault_dob_matches == 1
        frame["s01q03a"] = 32
        outside = next(iter(extract_members_from_s01(frame, survey_year=2018).values()))
        assert score_household_pair(outside, outside).nondefault_dob_matches == 0

    def test_exports_are_only_country_or_pooled_reports(self):
        assert set(audit.__all__) == {
            "audit_served_country_panel_links", "audit_cotedivoire_within_cluster_recovery",
            "audit_togo_panel_linkability", "validate_registered_panels", "run_all_audits",
        }
        assert all(callable(getattr(audit, name)) for name in audit.__all__)

    def test_a_head_alone_passes_the_loose_screen(self):
        head = _member(1, 1, 1970, rel=1)
        score = score_household_pair([head], [head])
        assert score.within_1_matches == score.head_match_1 == 1
        assert audit._same_key_verified(score)
        # The strict rule takes a head alone only as an exact singleton.
        assert audit._same_key_strict_verified(score)
        child = _member(2, 2, 1994)
        assert audit._same_key_verified(score_household_pair([head, child], [head, child]))
        larger = score_household_pair([head], [head, child])
        assert audit._same_key_verified(larger) and not audit._same_key_strict_verified(larger)

    def test_missing_departed_demographics_are_unavailable_even_with_number(self):
        key = (900001, 1)
        head = _member(1, 1, 1960, rel=1, age=58)
        departed = _member(1, None, None, preloaded_status=2, preload_pid=1, preload_rel=1)
        for has_demo in (False, True):
            result = evaluate_served_links(
                [(key, key)], {key: [head]}, {key: [departed]}, has_preload_demographics=has_demo,
            )
            served = result["served"]
            assert served["preloaded_departed_unavailable"] == 1
            assert served["preloaded_departed_comparable"] == 0
            assert "preloaded_departed_demo_y5_rate" not in served
            assert served["preloaded_all_demo_denominator"] == 0
            assert served["preloaded_all_demo_y5_rate"] is None
            assert not served.get("hh_head_current_or_departed_match")
            assert result["chance"]["n_links"] == 0
        # A comparable disagreement belongs in the denominator.
        wrong = replace(departed, preload_age=58, preload_sex=2)
        observed = audit._evaluate_link_set(
            [(key, key)], {key: [head]}, {key: [wrong]}, has_preload_demographics=True,
        )
        assert observed["preloaded_departed_comparable"] == 1
        assert observed["preloaded_all_demo_denominator"] == 1
        assert observed["preloaded_all_demo_y5_rate"] == 0.0
        assert observed["hh_head_current_or_departed_match"] == 0

    def test_current_number_lookup_and_both_demographics_required(self):
        key = (900001, 1)
        head = _member(1, 1, 1960, rel=1)
        later = replace(head, preloaded_status=1)
        result = audit._evaluate_link_set(
            [(key, key)],
            {key: [head, replace(head, pid=2, birth_year=None), replace(head, pid=3)]},
            {key: [later, replace(later, pid=2), replace(later, pid=3, sex=2), replace(later, pid=4)]},
            has_preload_demographics=False,
        )
        assert result["preloaded_current_total"] == 4
        assert result["preloaded_current_unavailable"] == 2
        assert result["preloaded_current_comparable"] == result["preloaded_all_demo_denominator"] == 2
        assert result["preloaded_all_demo_y5_rate"] == 0.5

    def test_absent_explicit_preload_number_is_not_the_current_number(self):
        key = (900001, 1)
        head = _member(1, 1, 1960, rel=1, age=58)
        current = replace(head, age=61, preloaded_status=1)
        gone = _member(1, None, None, preloaded_status=2, preload_sex=1, preload_age=58, preload_rel=1)
        for person in (current, gone):
            result = audit._evaluate_link_set(
                [(key, key)], {key: [head]}, {key: [person]}, has_preload_demographics=True,
            )
            assert result["preloaded_all_demo_denominator"] == 0
            assert result["preloaded_all_demo_y5_rate"] is None
            assert result["hh_with_preloaded_all_match_y5"] == 0

    def test_ultra_boundaries_and_independence_of_member_numbers(self):
        head = _member(1, 1, 1960, rel=1, dob=(1960, 3, 20))
        score = score_household_pair([head], [replace(head, pid=77)])
        assert score == score_household_pair([head], [head])
        anchor = replace(score, score=6.5)
        passes = audit._passes_match_tier
        assert passes(anchor, 5, 0, tier="ultra")
        assert not passes(anchor, 4.99, 0, tier="ultra")
        assert not passes(replace(anchor, score=6.49), 5, 0, tier="ultra")
        family = [_member(1, 1, 1973, rel=1), _member(2, 2, 1977, rel=2), _member(3, 1, 2001)]
        score = score_household_pair(family, family)
        assert score.ehcvm_core_pass and score.nondefault_dob_matches == 0
        core = replace(score, score=10)
        assert passes(core, 4.5, 2, tier="ultra")
        assert not passes(core, 4.5, 1, tier="ultra")
        assert not passes(core, 4.49, 2, tier="ultra")
        assert not passes(replace(core, score=9.99), 4.5, 2, tier="ultra")

    def test_unscorable_is_distinct_from_zero_and_below_threshold(self):
        a, b, c = (900001, 1), (900001, 2), (900002, 1)
        weak = [_member(1, 1, 1960)]
        result = match_within_clusters({a: weak}, {a: weak, c: weak}, [a, b, c])
        assert result["n_unevaluable"] == 2
        assert result["n_below_tier"] == 1
        assert result["n_unique_matched"] == result["n_ambiguous"] == 0
        assert result["n_unselected"] == 3
        no_evidence = match_within_clusters({a: weak, b: weak}, {b: [_member(2, 2, 1960)]}, [b])
        assert no_evidence["n_below_tier"] == 1
        assert no_evidence["n_ambiguous"] == no_evidence["n_unevaluable"] == 0
        assert match_within_clusters({}, {}, [])["unique_match_rate"] is None
        with pytest.raises(ValueError, match="Duplicate"):
            match_within_clusters({}, {}, [c, c])
        with pytest.raises(ValueError, match="tier"):
            match_within_clusters({}, {}, [], tier="invented")

    def test_reference_comparison_uses_both_endpoints(self):
        a, b, c, d, e = [(900001, j) for j in range(1, 6)]
        result = audit._compare_predictions([a, b, c, d], {a: b, b: c, c: d}, {a: b, b: a, d: d, e: e})
        assert result == {
            "n_registered": 4, "n_registered_candidates": 3, "n_registered_outside_pool": 1,
            "n_candidates_without_reference": 1, "n_selected_registered": 2,
            "n_selected_without_reference": 1, "n_correct": 1, "n_false_matches": 1,
            "n_registered_candidates_unselected": 1,
        }

    def test_unregistered_competitor_still_causes_collision_before_scoring_truth(self, monkeypatch):
        a, b = (900001, 1), (900001, 2)
        roster = [_member(1, 2, 1977, rel=1, dob=(1977, 4, 20))]
        late = pd.DataFrame({"grappe": [900001] * 2, "menage": [1, 2], "PanelHH": [1, 1]})
        data = audit._Rounds(2, late.iloc[:1], late, {a: roster}, {a: roster, b: roster}, {})
        events = []
        select = audit._select

        def select_first(best, tier):
            events.append("select")
            return select(best, tier)

        def reference(country, rounds):
            events.append("reference")
            return {a: a}

        monkeypatch.setattr(audit, "_select", select_first)
        result = audit._benchmark(lambda country: data, reference)
        assert events == ["select", "reference"] * 5
        pool = result["pooled"]
        assert pool["n_collisions_dropped"] == 10
        assert pool["n_selected_registered"] == pool["n_false_matches"] == 0
        assert pool["precision"] is pool["false_match_share"] is None
        assert pool["registered_candidate_recovery"] == 0

    def test_reference_refuses_unknown_waves_endpoints_and_duplicate_destinations(self):
        early = {"before": (900001, 1)}
        late = {"after": (900001, 2), "other": (900001, 3)}
        link = {"2021-22,after": "2018-19,before"}
        older = {"2014-15,later": "2011-12,earlier"}
        for invalid in (None, {}, older, {**link, "2021-22,other": "2018-19,before"},
                        {"2021-22,after": "2018,before"}, {"2021-22,after": None},
                        {"2021-22,unknown": "2018-19,before"}, {"2021-22,after": "2018-19,absent"}):
            with pytest.raises(ValueError) as error:
                audit._reference_links(invalid, "2018-19", early, late)
            assert "unknown" not in str(error.value) and "absent" not in str(error.value)
        assert audit._reference_links({**link, **older}, "2018-19", early, late, niger=True) == {
            (900001, 2): (900001, 1),
        }
        with pytest.raises(ValueError, match="nonempty"):
            audit._reference_links(older, "2018-19", early, late, niger=True)
        with pytest.raises(ValueError, match="Malformed"):
            audit._reference_links({**link, "2014-15": "2011-12"}, "2018-19", early, late, niger=True)
        with pytest.raises(ValueError, match="cluster"):
            audit._reference_links(link, "2018-19", early, {"after": (900002, 2)})

    @pytest.mark.parametrize("bad", [None, 1.5, float("inf"), "invalid", 1, 0, -1])
    def test_bad_keys_fail_before_truncation_or_overwrite(self, bad):
        frame = pd.DataFrame({"grappe": [900001] * 2, "menage": [1, bad]})
        with pytest.raises(ValueError, match="key"):
            audit._check_keys(frame)

    def test_checked_decimal_key_and_missing_roster_do_not_echo_source_values(self):
        frame = pd.DataFrame({"grappe": ["900001.0"], "menage": ["1.0"]})
        audit._check_keys(frame)
        assert audit._keys(frame) == [(900001, 1)]
        key = (900001, 1)
        with pytest.raises(ValueError, match="^Missing roster for a household comparison$"):
            evaluate_served_links([(key, key)], {}, {})
        data = audit._Rounds(1, frame, frame, {}, {}, {})
        counts = audit._roster_comparisons(data, [(key, key)])
        assert counts.pop("n_pairs") == 1
        assert counts.keys() == _report_schema()["Togo"]["served"].keys() - {"n_pairs"}
        assert set(counts.values()) == {0}

    def test_two_members_cannot_claim_the_same_preloaded_person(self, monkeypatch):
        def projection(path, columns):
            row = dict.fromkeys(columns, 1)
            row["grappe"] = 900001
            if "s01qpreload_pid" in columns:
                return pd.DataFrame([row, dict(row, membres__id=2)])
            return pd.DataFrame([row])

        monkeypatch.setattr(audit, "_read", projection)
        with pytest.raises(ValueError, match="Duplicate"):
            audit._load_rounds("Senegal", full_rosters=True)

    def test_benchmark_reads_no_link_pointers_or_weights_and_includes_2019(self, monkeypatch):
        def projection(path, columns):
            assert "ponderations" not in path.name
            assert not any(c.startswith(("s00q07", "s01qpreload")) for c in columns)
            assert "s01q00d" not in columns
            if path.name.startswith("s00"):
                return pd.DataFrame([{"grappe": 900001, "menage": 1, "PanelHH": 1}])[columns]
            later = "2021" in path.name
            rows = []
            for pid, year in enumerate([2019, 2020] if later else [1990], 1):
                row = dict.fromkeys(columns)
                row.update(grappe=900001, menage=1, s01q01=1, s01q02=1, s01q03c=year)
                row["membres__id" if later else "s01q00a"] = pid
                rows.append(row)
            return pd.DataFrame(rows)

        monkeypatch.setattr(audit, "_read", projection)
        for country in ("Togo", "Senegal"):
            data = audit._load_rounds(country)
            assert [p.birth_year for p in data.followup[(900001, 1)]] == [2019]

    @pytest.mark.parametrize("defect", ["noninterview", "weights", "flag", "prior", "roster", "status"])
    def test_conflicting_sources_fail_closed(self, monkeypatch, defect):
        def projection(path, columns):
            values = dict.fromkeys(columns, 1)
            values["grappe"] = 900001
            if path.name.startswith("ehcvm_ponderations") and defect == "weights":
                values["menage"] = 2
            if "s00q08" in columns and defect == "noninterview":
                values["s00q08"] = 3
            if "PanelHH" in columns and defect == "flag":
                values["PanelHH"] = 0
            if "s00q07d" in columns and defect == "prior":
                values["s00q07d"] = None
            if "membres__id" in columns and defect == "roster":
                values["menage"] = 2
            if "s01q00aa" in columns and defect == "status":
                values["s01q00aa"] = 9
            return pd.DataFrame([values])

        monkeypatch.setattr(audit, "_read", projection)
        with pytest.raises(ValueError, match="different household keys|conflicting|prior-interview|retention"):
            audit._load_rounds("Benin" if defect == "status" else "CotedIvoire")

    def test_unknown_country_and_absent_source_do_not_start_a_read(self, monkeypatch):
        from lsms_library.local_tools import LocalSourceUnavailable

        def unavailable(path):
            raise LocalSourceUnavailable("not admitted")

        monkeypatch.setattr(audit, "local_source_only", unavailable)
        monkeypatch.setattr(audit, "get_dataframe", lambda *a, **kw: pytest.fail("unexpected read"))
        with pytest.raises(ValueError, match="country"):
            audit._load_rounds("invented")
        with pytest.raises(ValueError, match="Benin or Senegal"):
            audit.audit_served_country_panel_links("invented")
        for read in (validate_registered_panels, audit._civ_headers):
            with pytest.raises(LocalSourceUnavailable) as failure:
                read()
            _check("not admitted" not in str(failure.value))
            _check(failure.value.__context__ is None and failure.value.__cause__ is None)
        with pytest.raises(ValueError, match="n_permutations"):
            audit.audit_cotedivoire_within_cluster_recovery(n_permutations=0)
        with pytest.raises(ValueError, match="n_permutations"):
            audit.run_all_audits(n_permutations=0)

    def test_header_search_distinguishes_current_numbers_and_prior_fields(self):
        current = ["grappe", "menage", "household_id", "hhid", "membres__id", "numind", "PanelHH"]
        assert not audit._header_summary(current)["has_prior_name_hint"]
        for name in ("HHID_2018", "numind18", "s00q07F2", "s01qPreload_pid", "s21_link",
                     "previous_id", "old_hhid", "pid_old", "id_precharge"):
            assert audit._header_summary(current + [name])["has_prior_name_hint"]


def _invented_projection(path, columns):
    """Four households in two clusters, with both alternatives available."""
    rows = []
    for cluster in (900001, 900002):
        for number in (1, 2):
            row = dict.fromkeys(columns, 1)
            row.update(grappe=cluster, menage=number, s01q03c=1980, s01q04a=38)
            if "s00q07f1" in columns:
                row.update(s00q07f1=None, s00q07f2=None)
            rows.append(row)
    return pd.DataFrame(rows)[columns]


class TestPublicationBoundary:
    def test_unrequested_departure_field_cannot_change_the_attested_roster(self, monkeypatch):
        monkeypatch.setattr(audit, "_read", _invented_projection)
        original = audit._load_rounds("CotedIvoire")

        def overwide(path, columns):
            return _invented_projection(path, columns).assign(s01q00aa=2)

        monkeypatch.setattr(audit, "_read", overwide)
        actual = audit._load_rounds("CotedIvoire")
        assert original.projection_digest == actual.projection_digest
        assert original.followup and actual.followup == original.followup

    def test_source_fingerprint_precedes_eligibility_and_preserves_numeric_changes(self, monkeypatch):
        def project(path, columns):
            frame = _invented_projection(path, columns)
            if "membres__id" in columns:
                newborn = frame.iloc[:1].assign(membres__id=2, s01q03c=2020, s01q04a=age)
                frame = pd.concat([frame, newborn], ignore_index=True)
            return frame

        monkeypatch.setattr(audit, "_read", _invented_projection)
        original = audit._load_rounds("Benin")
        monkeypatch.setattr(audit, "_read", project)
        age = 1.
        extra = audit._load_rounds("Benin")
        age = 1.0000000000000002
        changed = audit._load_rounds("Benin")
        assert original.followup == extra.followup == changed.followup
        assert len({r.projection_digest for r in (original, extra, changed)}) == 3
        age = float("inf")
        with pytest.raises(ValueError, match="Cannot verify"):
            audit.validate_registered_panels()

    @pytest.mark.parametrize("country", ["Benin", "Senegal", "Togo"])
    @pytest.mark.parametrize("aligned", [True, False], ids=["paired", "different-rename"])
    @private_held_check
    def test_partial_private_maps_and_matching_projections(self, monkeypatch, tmp_path, country, aligned):
        from lsms_library.paths import data_root

        monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
        data_root.cache_clear()
        monkeypatch.setattr(audit, "_read", _invented_projection)
        old = "2018" if country == "Togo" else "2018-19"
        c = ll.Country(country)
        row = pd.Series([900001, 1])
        source = c["2021-22"].formatting_functions["i"](row)
        target = c[old].formatting_functions["i"](row)
        panel = {"2021-22," + source: old + "," + target}
        updated = {old: {}, "2021-22": {source: target if aligned else "invented-rename"}}
        folder = tmp_path / country / "_"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "panel_ids.json").write_text(json.dumps(panel))
        (folder / "updated_ids.json").write_text(json.dumps(updated))
        loaded = ll.Country(country)
        _check(loaded.panel_ids == panel and loaded.updated_ids == updated)
        # Exercise the map guard independently of the complete-source guard.
        rounds = audit._load_rounds(country, full_rosters=country != "Togo", togo_indicators=country == "Togo")
        with pytest.raises(ValueError, match="Cannot verify"):
            audit._registered(country, rounds)
        with pytest.raises(ValueError, match="Cannot verify"):
            if country == "Togo":
                audit.audit_togo_panel_linkability()
            else:
                audit.audit_served_country_panel_links(country)

    def test_no_export_accepts_an_unreviewed_projection(self, monkeypatch):
        monkeypatch.setattr(audit, "_read", _invented_projection)
        for public in (audit.validate_registered_panels, audit.audit_cotedivoire_within_cluster_recovery,
                       audit.audit_togo_panel_linkability, audit.run_all_audits):
            with pytest.raises(ValueError, match="Cannot verify"):
                public()
        monkeypatch.delitem(audit._PANELS, "Niger")
        with pytest.raises(ValueError, match="complete five-panel"):
            audit.validate_registered_panels()

    def test_only_reviewed_public_controls_and_no_source_error_chain(self, monkeypatch):
        def fail(*args, **kwargs):
            raise KeyError("invented-reader-marker")

        monkeypatch.setattr(audit, "_read", fail)
        with pytest.raises(ValueError, match="seed"):
            audit.audit_served_country_panel_links("Benin", seed=123)
        for public in (audit.audit_togo_panel_linkability, audit.audit_cotedivoire_within_cluster_recovery,
                       audit.run_all_audits):
            with pytest.raises(ValueError, match="n_permutations"):
                public(n_permutations=1)
            with pytest.raises(ValueError, match="seed"):
                public(seed=123)
            with pytest.raises(ValueError, match="Cannot verify") as failure:
                public()
            _check("invented-reader-marker" not in str(failure.value))
            _check(failure.value.__context__ is None and failure.value.__cause__ is None)

    def test_schema_rejects_prefixed_fields_and_misplaced_counts(self):
        for key in ("E2_invented", "n_correct"):
            with pytest.raises(pytest.fail.Exception):
                _assert_aggregate({key: 1}, _fields("n_links"))
        with pytest.raises(pytest.fail.Exception):
            _assert_aggregate({"n_links": ["invented"]}, _fields("n_links"))

    def test_fixture_and_held_check_fail_only_with_fixed_names(self, monkeypatch):
        def broken(**kwargs):
            raise KeyError("invented-reader-marker")

        monkeypatch.setattr(audit, "run_all_audits", broken)
        case = TestHeldData()
        invalid = {"Benin": {"n_households_2018": "invented"}}
        checks = [(reports.__wrapped__, (_HELD_SOURCES,))]
        checks.extend((getattr(case, name), (invalid,)) for name in dir(case) if name.startswith("test_"))
        for check, args in checks:
            with pytest.raises(pytest.fail.Exception) as failure:
                check(*args)
            _check(str(failure.value) == check.__name__ + " failed during a held comparison")
            _check(failure.value.pytrace is False)
            _check(failure.value.__context__ is None and failure.value.__cause__ is None)

    def test_food_walk_refuses_mixed_states_without_examples(self):
        from lsms_library import _ehcvm_togo_civ_nsu_audit as nsu

        before, after = "invented-source", "invented-target"
        index = pd.MultiIndex.from_product([["2021-22"], [before, after]], names=["t", "i"])
        frame = pd.DataFrame({"Quantity": [1., 2.]}, index=index)
        maps = {"2021-22": {before: after}}
        with pytest.raises(nsu.IdWalkError) as failure:
            nsu._without_walk_examples(nsu.id_walk, frame, maps, state="raw")
        _check("invented" not in str(failure.value))
        _check(failure.value.__context__ is None and failure.value.__cause__ is None)
        walked = nsu._without_walk_examples(nsu.id_walk, frame.iloc[:1], maps, state="raw")
        assert walked.index.equals(index[1:])


# Every source run_all_audits reads, below countries/. The audit admits local
# sources only and never downloads, so a data root that has not read them yet
# (a fresh CI shard) must fetch them first through the ordinary reader, as the
# held checks of GH #794 and #2629 do. A source the audit gains belongs here.
_HELD_SOURCES = tuple(
    f"{country}/{wave}/{folder}/{stem}_{suffix}{year}.dta"
    for country, suffix, early in (
        ("Benin", "ben", ("2018-19", "Data", "ben")),
        ("Senegal", "sen", ("2018-19", "Data", "sen")),
        ("Mali", "mli", ("2018-19", "Data", "mli")),
        ("Niger", "ner", ("2018-19", "Data", "ner")),
        ("Togo", "tgo", ("2018", "Data1", "tgo")),
        ("CotedIvoire", "civ", ("2018-19", "Data/Menage", "CIV")),
    )
    for wave, folder, suffix, year in (early + ("2018",), ("2021-22", "Data", suffix, "2021"))
    for stem in ("s00_me", "s01_me")
) + tuple(
    f"{country}/2021-22/Data/{stem}_{suffix}2021.dta"
    for country, suffix, stems in (
        ("Togo", "tgo", ("ehcvm_ponderations",)),
        ("CotedIvoire", "civ", ("ehcvm_ponderations", "ehcvm_individu", "ehcvm_menage", "ehcvm_welfare")),
    )
    for stem in stems
)


@pytest.fixture(scope="module")
@private_held_check
def held_sources():
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    for source in _HELD_SOURCES:
        get_dataframe(str(countries_root() / source))      # as the shard plugin fetches a source
    return _HELD_SOURCES


@pytest.fixture(scope="module")
@private_held_check
def reports(held_sources):
    return audit.run_all_audits(n_permutations=3, seed=2425)


@pytest.mark.requires_s3
class TestHeldData:
    """Country totals and pooled validation only. No respondent-level fixtures."""

    @private_held_check
    def test_aggregate_boundary(self, reports):
        _assert_aggregate(reports)
        # Pin every reported primitive, including the operands of differences
        # and the rates that could recover a withheld count. These fingerprints
        # cover complete reviewed reports at d0fbb6b7a. The validation report
        # has since gained three counts for each country, Togo's links the 29
        # corrections by name of 2026-12-31 (GH #2748), and Benin's the 45 roster
        # continuations of the same day (GH #1738).
        reviewed = {
            "Benin": "bf39a2c11f409183f3a8e8ec7e2519b41910599fb70f7331c5b508d57ad04ac9",
            "CotedIvoire": "629124c08fc370b5ff443c5cc438dd239bb121a4174b272a49b1312da922d139",
            "Senegal": "b8611ffef5ff508a55461f649c36c879dc73512ca5818237dc960fb16e401df5",
            "Togo": "4e7b03b4dab8576423676086f1a4e48fab503f8c46f1593f6da099085398e6e9",
            "validation": "0e12cd7fa887e9d0dcb954067fb7742603c45f9580c2de99c83adcc8ca583679",
        }
        for name, digest in reviewed.items():
            payload = json.dumps(reports[name], sort_keys=True, separators=(",", ":"), allow_nan=False)
            _check(hashlib.sha256(payload.encode()).hexdigest() == digest)
        for country in ("Benin", "Senegal"):
            _check("unlinked_recurring_same_key" not in reports[country])
            for arm in ("served", "chance"):
                metrics = reports[country][arm]
                for field in ("preloaded_departed_pid_in_18", "preloaded_departed_demo_y5",
                              "hh_zero_overlap_all_y5"):
                    _check(field not in metrics and field + "_rate" not in metrics)
                if country == "Senegal":
                    _check("preloaded_current_pid_sex_y5" not in metrics)
                    _check("preloaded_current_pid_sex_y5_rate" not in metrics)
        _check("strata" not in reports["Togo"])
        _check("wiring_options" not in reports["Togo"])

    @private_held_check
    def test_benin_excludes_departed_members_without_demographics(self, reports):
        result = reports["Benin"]
        _check(result["n_households_2018"] == 8012)
        _check(result["n_households_2021"] == 8032)
        _check(result["n_links"] == result["n_same_grappe_menage"] == 6860)
        _check(result["n_unlinked_recurring_keys"] == 134)
        _check(not result["has_preload_demographics"])
        served, chance = result["served"], result["chance"]
        _check(served["n_links"] == chance["n_links"] == 6860)
        _check(served["preloaded_current_total"] == 31059)
        _check(served["preloaded_departed_total"] == served["preloaded_departed_unavailable"] == 5851)
        _check(served["preloaded_departed_comparable"] == 0)
        _check(served["preloaded_current_unavailable"] == 284)
        _check(served["preloaded_current_comparable"] == served["preloaded_all_demo_denominator"] == 30775)
        _check(served["preloaded_all_demo_y5"] == served["preloaded_current_pid_sex_y5"] == 26436)
        _check(served["preloaded_all_demo_y5_rate"] == round(26436 / 30775, 6))
        _check(served["preloaded_current_pid_sex_y1"] == 19984)
        _check(chance["preloaded_current_comparable"] == 22306)
        _check(chance["preloaded_current_pid_sex_y5_rate"] == round(4607 / 22306, 6))
        _check((served["hh_with_preloaded_current_match_y5"], chance["hh_with_preloaded_current_match_y5"]) == (6459, 2735))
        _check("hh_head_current_or_departed_match" not in served)
        _check((served["hh_head_current_match"], chance["hh_head_current_match"]) == (5014, 1205))
        _check((served["hh_zero_overlap_current_y5"], chance["hh_zero_overlap_current_y5"]) == (281, 1778))

    @private_held_check
    def test_senegal_includes_renumbered_links_and_partial_preloads(self, reports):
        result = reports["Senegal"]
        _check(result["n_households_2018"] == 7156)
        _check(result["n_households_2021"] == 7120)
        _check(result["n_links"] == result["n_same_grappe"] == 6366)
        _check(result["n_same_grappe_menage"] < result["n_links"])
        _check(result["n_unlinked_recurring_keys"] == 76)
        _check(result["has_preload_demographics"])
        served, chance = result["served"], result["chance"]
        _check(served["n_links"] == chance["n_links"] == 6366)
        _check(served["preloaded_current_total"] == 46494)
        _check(served["preloaded_departed_total"] == 14837)
        _check(served["preloaded_departed_unavailable"] == 81)
        _check(served["preloaded_departed_comparable"] == 14756)
        _check(served["preloaded_all_demo_denominator"] == 60951)
        _check(served["preloaded_all_demo_y5_rate"] == round(57748 / 60951, 6))
        _check(chance["preloaded_all_demo_denominator"] == 39222)
        _check(chance["preloaded_all_demo_y5_rate"] == round(5740 / 39222, 6))
        _check(served["hh_head_current_match"] == 5218)
        _check(served["hh_head_current_or_departed_match"] == 5764)
        _check(chance["hh_head_current_or_departed_match"] == 974)
        _check(served["hh_zero_overlap_current_y5"] < chance["hh_zero_overlap_current_y5"])

    @private_held_check
    def test_civ_headers_and_interviews(self, reports):
        result = reports["CotedIvoire"]
        headers = result["headers"]
        _check({name: h["n_columns"] for name, h in headers.items()} == {
            "s00_me": 29, "s01_me": 57, "ehcvm_individu": 57, "ehcvm_menage": 38, "ehcvm_welfare": 44,
        })
        _check(not any(h["has_prior_name_hint"] for h in headers.values()))
        _check(not headers["s00_me"]["has_s00q07f1_f2"])
        _check(not headers["s01_me"]["has_s01q00aa"])
        _check(not headers["s01_me"]["has_s01qpreload_cols"])
        _check(headers["s01_me"]["has_membres_id"])
        _check(headers["s01_me"]["s01q00_follows_proxy_indicator"])
        _check(headers["ehcvm_individu"]["has_numind"])
        for name in ("ehcvm_individu", "ehcvm_menage", "ehcvm_welfare"):
            _check(headers[name]["hhid_is_current_on_complete_rows"])
            _check(headers[name]["complete_components"] == (name != "ehcvm_menage"))
        _check(result["n_cover_rows"] == 13693)
        _check(result["n_non_interviews"] == 728)
        _check(result["n_households_2021"] == 12965)
        _check(result["n_grappes_2018"] == 1084)
        _check(result["n_shared_grappes"] == result["n_grappes_2021_interviewed"] == 1081)
        _check(result["n_households_2018"] == 12992)
        _check(result["n_panel_flagged_interviewed"] == 8854)
        _check(result["n_panel_flagged_key_in_2018"] == 8397)
        _check(result["n_panel_flagged_new_key"] == 457)
        _check(result["n_nonpanel_interviewed"] == 4111)
        _check(result["n_nonpanel_s00q07d_oui"] == 240)
        _check(result["n_s00q07d_oui"] == 9094)

    @private_held_check
    def test_civ_selection_and_shuffles_are_not_precision(self, reports):
        result = reports["CotedIvoire"]
        _check(result["panel_or_prior_interview"] == {
            "n_candidates": 9094, "n_evaluated": 9094, "n_comparisons": 109031,
            "selection_percent_rounded": 48,
        })
        for tier, selected, same, shuffled in (
            ("dob_anchor", 3706, 264, 23), ("ehcvm_rule", 2577, 182, 100),
            ("ultra", 4324, 323, 75), ("high", 4729, 358, 157),
        ):
            group = result["tiers"][tier]
            panel, control = group["panel_flagged"], group["shuffled_clusters"]
            _check(panel["n_evaluated"] == panel["n_candidates"] == 8854)
            _check(panel["n_comparisons"] == 106151)
            _check(panel["n_unique_matched"] == selected)
            _check(panel["n_same_menage"] == same)
            _check(panel["n_different_menage"] == selected - same)
            _check(panel["n_unselected"] == 8854 - selected)
            _check(not {"precision", "n_false_matches", "n_collisions_dropped", "n_raw_matched"} & panel.keys())
            _check(control == {
                "n_permutations": 3, "seed": 2425, "n_evaluated": 26562, "n_selected": shuffled,
                "selection_rate": round(shuffled / 26562, 6),
            })
        primary = result["tiers"]["ultra"]["panel_flagged"]
        _check(primary["n_ambiguous"] == 168)
        _check(primary["n_below_tier"] == 4362)
        _check(primary["n_unevaluable"] == 0)

    @private_held_check
    def test_togo_checks_the_integrated_register_against_both_flags(self, reports):
        result = reports["Togo"]
        _check(result["currently_serves_panel_ids"] and result["weights_rule_matches_register"])
        # The flag's 4,044, less 470-7, plus 26 households linked by name.
        _check((result["n_served_panel_ids"], result["n_pond_panel_eq_1"]) == (4069, 4044))
        _check(result["n_households_2018"] == 6171)
        _check(result["n_households_2021"] == 6462)
        _check(result["n_recurring_keys"] == 5441)
        _check(result["n_panelhh_flagged"] == 4377)
        _check(result["n_panelhh_recurring_flagged"] == 4366)
        _check(result["n_weights_only_recurring"] == 109)
        _check(result["n_cover_only_recurring"] == 431)
        _check(result["n_additional_strict_screen"] == 117)
        _check(result["n_s00q07d_eq_1"] == 3938)
        _check(result["s01q00aa_nonnull_rows"] == 0)
        _check(result["s01q00d_oublie_rows"] == 17631)
        _check(result["s01q00d_nouveau_rows"] == 1321)
        _check(result["s00q07f_audit"] == {
            "vague1_populated": 0, "vague2_populated": 1941,
            "differs_from_current_key": 55, "all_differences_comparable": False,
        })
        served, chance = result["served"], result["chance"]
        _check(served["n_evaluated"] == chance["n_evaluated"] == 4069)
        _check(served["eligible_followup_members"] == chance["eligible_followup_members"] == 18376)
        _check((served["members_within_one"], chance["members_within_one"]) == (9650, 2283))
        _check((served["head_within_five"], chance["head_within_five"]) == (3002, 627))
        _check((served["no_member_within_two"], chance["no_member_within_two"]) == (452, 2068))
        _check((served["no_member_within_five"], chance["no_member_within_five"]) == (244, 1450))
        _check((served["loose_screen"], chance["loose_screen"]) == (3074, 602))
        _check(result["recurring_cover"]["n_pairs"] == 4366)
        _check(result["recurring_cover_ultra"]["n_unique_matched"] == 1283)
        _check("n_different_menage" not in result["recurring_cover_ultra"])
        _check(result["shuffled_clusters"]["n_evaluated"] == 3 * 4366)

    @private_held_check
    def test_five_panel_benchmark_exact_denominators(self, reports):
        result = reports["validation"]
        _check(result["tier"] == "ultra")
        countries = result["countries"]
        expected = {
            # Interviews, registered EHCVM links, candidates, comparisons, selected with
            # reference, false matches, selected without reference.
            "Benin": (8032, 6860, 6889, 82431, 2515, 4, 1),
            "Togo": (6462, 4069, 4377, 50866, 1267, 2, 16),
            "Senegal": (7120, 6366, 6127, 73452, 3976, 3, 1),
            "Mali": (6143, 5029, 5023, 60216, 1562, 5, 0),
            "Niger": (6622, 5031, 5055, 60469, 2431, 2, 0),
        }
        _check(countries.keys() == expected.keys())
        for country, (n, links, candidates, pairs, scored, false, unknown) in expected.items():
            _check(countries[country] == {
                "n_households_2021": n, "n_registered": links, "n_unlinked": n - links,
                "n_candidates": candidates, "n_evaluated": candidates, "n_comparisons": pairs,
                "n_selected_registered": scored, "n_correct": scored - false,
                "n_false_matches": false, "n_selected_without_reference": unknown,
            })
        pooled = result["pooled"]
        _check(pooled["n_households_2021"] == 34379)
        _check(pooled["n_registered"] == 27355)
        _check(pooled["n_unlinked"] == 7024)
        _check(pooled["n_candidates"] == pooled["n_evaluated"] == 27471)
        _check(pooled["n_comparisons"] == 327434)
        _check(pooled["n_unevaluable"] == 0)
        _check(pooled["n_exact_score_ties"] == 838)
        _check(pooled["n_collisions_dropped"] == 22)
        _check(pooled["n_below_tier"] == 14842)
        _check(pooled["n_unselected"] == 15702)
        _check(pooled["n_registered_candidates"] == 26929)
        _check(pooled["n_registered_outside_pool"] == 426)
        _check(pooled["n_registered_candidates_unselected"] == 15178)
        _check(pooled["n_candidates_without_reference"] == 542)
        _check(pooled["n_unique_matched"] == 11769)
        _check(pooled["n_selected_without_reference"] == 18)
        _check(pooled["n_selected_registered"] == 11751)
        _check(pooled["n_correct"] == 11735)
        _check(pooled["n_false_matches"] == 16)
        _check(pooled["precision"] == round(11735 / 11751, 6))
        _check(pooled["false_match_share"] == round(16 / 11751, 6))
        _check(pooled["registered_candidate_recovery"] == round(11735 / 26929, 6))
        _check(pooled["confirmed_share_of_selections"] == round(11735 / 11769, 6))
