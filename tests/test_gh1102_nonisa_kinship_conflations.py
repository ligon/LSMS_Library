"""Tests for GH #1102 non-ISA kinship conflations & corpus bare-`Other` census.

Two tiers:
  1. Offline unit, static 38-country bare-`Other` census, and structural AST /
     ``_BUILD_TRANSFORMS`` zero-hash-coupling tests (always run, zero external
     data, zero real household IDs, synthetic IDs prefixed ``'syn_hh_*'`` /
     ``'syn_ea_*'``, zero hardcoded 64-char hex hashes).
  2. Held-data L1 verification (``@pytest.mark.requires_s3``): pins exact row
     counts, relationship code cards, anonymized demographic/co-residence
     profiles, ``(Generation, Distance, Affinity)`` counterfactual shifts,
     ``household_characteristics`` byte-identity, and the Kosovo GH #1103
     historical and current comparisons across ``Timor-Leste``, ``Cambodia``, ``Guyana``,
     ``Azerbaijan``, and ``Kosovo``.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _nonisa_kinship_conflations_audit as nka
from lsms_library.country import _expand_kinship, _load_kinship_map


_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _synthetic_roster() -> pd.DataFrame:
    """Build a synthetic multi-wave roster using non-numeric prefixed IDs only."""
    rows = [
        ("2001", "syn_hh_01", "syn_ea_01", "1", "M", 45.0, "head"),
        ("2001", "syn_hh_01", "syn_ea_01", "2", "F", 40.0, "wife/husband"),
        ("2001", "syn_hh_01", "syn_ea_01", "3", "M", 12.0, "other"),
        ("2007-08", "syn_hh_02", "syn_ea_02", "1", "M", 50.0, "Head"),
        ("2007-08", "syn_hh_02", "syn_ea_02", "2", "F", 14.0, "Adopted/stepchild"),
        ("2007-08", "syn_hh_02", "syn_ea_02", "3", "F", 8.0, "Other"),
        ("1992", "syn_hh_03", "syn_ea_03", "1", "M", 42.0, "Head of Household"),
        ("1992", "syn_hh_03", "syn_ea_03", "2", "M", 4.0, "Servant/Employee/Other non-relative"),
        ("1992", "syn_hh_03", "syn_ea_03", "3", "F", 11.0, "Servant/Employee/Other non-relative"),
        ("2019-20", "syn_hh_04", "syn_ea_04", "1", "F", 48.0, "Head"),
        ("2019-20", "syn_hh_04", "syn_ea_04", "2", "F", 16.0, "Adopted child/Foster child"),
    ]
    idx = pd.MultiIndex.from_tuples(
        [(t, i, v, pid) for t, i, v, pid, *_ in rows],
        names=["t", "i", "v", "pid"],
    )
    raw = pd.DataFrame(
        {
            "Sex": pd.array([r[4] for r in rows], dtype="string"),
            "Age": pd.array([r[5] for r in rows], dtype="Float64"),
            "Relationship": pd.array([r[6] for r in rows], dtype="string"),
        },
        index=idx,
    )
    return _expand_kinship(raw)


class TestKinshipYmlLookupAndCounterfactualsOffline:
    def test_current_gh1102_tuples_and_ghana_precedent(self):
        kmap = _load_kinship_map()
        assert kmap["Adopted/Stepchild"] == (-1, 0, "step")
        assert kmap["Adopted Child/Foster Child"] == (-1, 0, "foster")
        assert kmap["Servant/Employee/Other Non-Relative"] == (0, 0, "servant")
        assert kmap["Other"] == (0, 0, "unrelated")
        # Precedents in force:
        assert kmap["Adopted Child"] == (-1, 0, "consanguineal")
        assert kmap["Foster Child"] == (-1, 0, "foster")
        assert kmap["Stepchild"] == (-1, 0, "step")
        assert kmap["Adopted/Foster/Stepchild"] == (-1, 0, None)
        assert kmap["Other Non-Relative Including Boarder"] == (0, 0, "guest")
        # #1103 retired the Kosovo-only keys. The prior observations remain
        # checkable without adding those labels to the live dictionary.
        retired = {"Wife/Hus", "Sister/B", "Grandfat", "Niece/Ne", "Other Re"}
        assert retired.isdisjoint(kmap)
        assert nka._KOSOVO_BEFORE_1103[5] == (
            "Niece/Ne", (-1, 2, "consanguineal"), (-1, 1, "consanguineal"),
        )
        assert nka._KOSOVO_BEFORE_1103[12] == (
            "Other re", (0, 0, "unrelated"), (None, None, "consanguineal"),
        )
        assert kmap["Niece/Nephew"] == (-1, 1, "consanguineal")
        assert kmap["Other Relative"] == (None, None, "consanguineal")

    def test_resolve_kinship_label_matches_expand_kinship_order(self):
        assert nka.resolve_kinship_label("other") == ("Other", (0, 0, "unrelated"))
        assert nka.resolve_kinship_label("OTHER") == ("Other", (0, 0, "unrelated"))
        assert nka.resolve_kinship_label("Adopted/stepchild") == (
            "Adopted/Stepchild",
            (-1, 0, "step"),
        )
        assert nka.resolve_kinship_label("Adopted child/Foster child") == (
            "Adopted Child/Foster Child",
            (-1, 0, "foster"),
        )
        assert nka.resolve_kinship_label("Servant/Employee/Other non-relative") == (
            "Servant/Employee/Other Non-Relative",
            (0, 0, "servant"),
        )
        assert nka.resolve_kinship_label(None) == (None, None)

        catchalls = nka.find_bare_other_kinship_keys()
        assert set(catchalls) == {"Other", "Other (Specify)", "Autre"}
        assert nka.resolve_kinship_label("Other re") == (None, None)
        assert all(v == (0, 0, "unrelated") for v in catchalls.values())

    def test_synthetic_counterfactual_simulation_and_profiles(self):
        hr = _synthetic_roster()
        assert len(hr) == 11

        sim_global = nka.simulate_kinship_reclassification(
            hr,
            overrides={
                "Adopted/Stepchild": (-1, 0, None),
                "Adopted Child/Foster Child": (-1, 0, None),
                "Servant/Employee/Other Non-Relative": (0, 0, None),
                "Other": (None, None, None),
            },
        )
        assert sim_global["n_rows_changed"] == 6
        assert sim_global["n_hh_changed"] == 4
        assert sim_global["n_generation_changed"] == 2  # two bare Other rows
        assert sim_global["n_distance_changed"] == 2
        assert sim_global["n_affinity_changed"] == 6
        assert sim_global["nulls_before"] == {"Generation": 0, "Distance": 0, "Affinity": 0}
        assert sim_global["nulls_after"] == {"Generation": 2, "Distance": 2, "Affinity": 6}
        assert sim_global["dtypes_after"] == {
            "Generation": "Int64",
            "Distance": "Int64",
            "Affinity": "string",
        }
        assert sim_global["household_characteristics_invariant"] is True

        # Wave-scoped override moves ONLY the named (wave, label) pair.
        sim_scoped = nka.simulate_kinship_reclassification(
            hr, scoped_overrides={("2001", "other"): (None, None, None)}
        )
        assert sim_scoped["n_rows_changed"] == 1
        assert sim_scoped["n_hh_changed"] == 1
        assert sim_scoped["per_label_shifts"] == [
            {
                "wave": "2001",
                "Relationship": "other",
                "before": (0, 0, "unrelated"),
                "after": (None, None, None),
                "n_rows": 1,
            }
        ]
        assert sim_scoped["household_characteristics_invariant"] is True

        # Demographic profile on synthetic code-9 children.
        prof = nka.profile_relationship_group(
            hr, hr["Relationship"].eq("Servant/Employee/Other non-relative")
        )
        assert prof["n_rows"] == 2
        assert prof["n_hh"] == 1
        assert prof["age_lt_15"] == 2
        assert prof["hh_only_children_lt_15"] == 1
        assert prof["hh_both_child_lt_15_and_adult_ge_18"] == 0
        assert prof["age_diff_vs_head_bands"]["child_gen_lt_minus15"] == 2


def test_kosovo_compares_people_before_counting(monkeypatch):
    # Use unrelated synthetic keys only. Two codes share one Stata label.
    idx = pd.MultiIndex.from_product(
        [["2000"], ["syn_hh"], ["syn_ea"], ["first", "second", "third"]],
        names=["t", "i", "v", "pid"],
    )
    raw = pd.DataFrame(
        {"raw_code": [3, 8, 8], "raw_label": ["Son/Daug"] * 3},
        index=idx.droplevel(["t", "v"]),
    )
    labels = ["Son/Daughter", "Son/Daughter-in-law", "Son/Daughter-in-law"]
    roster = _expand_kinship(pd.DataFrame({"Relationship": labels}, index=idx))
    check = nka._kosovo_code_comparison

    clean = check(raw, roster.iloc[::-1])
    assert not clean["current_mismatch"].any()
    assert clean.loc[clean["historical_tuple_error"], "n_rows"].sum() == 2
    assert clean["served_tuple"].tolist() == [
        (-1, 0, "consanguineal"), (-1, 0, "affinal"),
    ]

    # A swap preserves all marginal counts. A partial regression affects only
    # one member of code 8. Label-only and tuple-only errors must both count.
    swapped = roster.iloc[[1, 0, 2]].set_axis(idx)
    report = check(raw, swapped)
    wrong = report.loc[report["current_mismatch"]]
    assert dict(zip(wrong["raw_code"], wrong["n_rows"])) == {3: 1, 8: 1}
    assert report.loc[report["historical_tuple_error"], "n_rows"].sum() == 2
    for column, wrong_answer in (("Relationship", "Son/Daug"), ("Affinity", pd.NA)):
        partial = roster.copy()
        partial.loc[idx[-1], column] = wrong_answer
        report = check(raw, partial)
        assert report.loc[report["current_mismatch"], "n_rows"].sum() == 1

    with pytest.raises(ValueError, match="complete and unique"):
        check(raw, swapped.iloc[[0, 0, 2]])
    with pytest.raises(ValueError, match="complete and unique"):
        check(raw.iloc[[0, 0, 2]], roster)
    with pytest.raises(ValueError, match="different people"):
        check(raw, roster.iloc[:-1])
    with pytest.raises(ValueError, match="different people"):
        check(raw.iloc[:-1], roster)
    with pytest.raises(ValueError, match="different source label"):
        check(raw.assign(raw_label="Other"), roster)
    with pytest.raises(ValueError, match="lacks pre-#1103 observations"):
        check(raw.assign(raw_code=13), roster)

    # A later dictionary edit can move today's target without rewriting
    # what the historical audit measured against its full-label dictionary.
    changed = dict(_load_kinship_map())
    changed["Son/Daughter-In-Law"] = (-1, 0, "consanguineal")
    monkeypatch.setattr(nka, "_load_kinship_map", lambda: changed)
    report = check(raw, roster)
    assert report.loc[report["historical_tuple_error"], "n_rows"].sum() == 2
    assert report.loc[report["current_mismatch"], "n_rows"].sum() == 2


class TestCorpusWideBareOtherStaticCensus:
    def test_all_configured_countries_and_waves_classified(self):
        census = nka.census_all_countries_bare_other()
        tbl = census["table"]

        assert census["n_configured_countries"] == len(ll.countries())
        assert census["n_configured_countries"] == 38
        assert census["n_household_roster_countries"] == 37
        assert set(tbl["country"]) == set(ll.countries())
        assert tbl["bare_other_status"].isna().sum() == 0

        # Confirmed bare-Other waves outside PR #1891:
        unscoped = tbl.loc[
            tbl["bare_other_status"].isin(
                {"confirmed_bare_other_inline", "confirmed_bare_other_held_dta"}
            ),
            ["country", "wave"],
        ]
        assert set(map(tuple, unscoped.to_numpy())) == {
            ("Azerbaijan", "1995"),
            ("Kosovo", "2000"),
            ("Timor-Leste", "2001"),
            ("Timor-Leste", "2007-08"),
        }

        # PR #1891 scoped baseline waves:
        scoped = tbl.loc[
            tbl["bare_other_status"] == "scoped_override_pr1891",
            ["country", "wave"],
        ]
        assert set(map(tuple, scoped.to_numpy())) == {
            ("Malawi", "2004-05"),
            ("Uganda", "2005-06"),
        }

        # Pre-kinship remapped bare-Other waves:
        remapped = tbl.loc[
            tbl["bare_other_status"] == "remapped_before_kinship",
            ["country", "wave"],
        ]
        assert set(map(tuple, remapped.to_numpy())) == {
            ("EthiopiaRHS", "1989"),
            ("GhanaLSS", "2012-13"),
        }


class TestBuildClosureAndCacheHashIsolation:
    def test_audit_module_not_imported_by_package_or_builders(self):
        pkg_root = Path(ll.__file__).resolve().parent
        audit_file = Path(nka.__file__).resolve()
        offenders: list[str] = []
        for py_file in sorted(pkg_root.rglob("*.py")):
            if py_file.resolve() == audit_file:
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_nonisa_kinship_conflations_audit" in alias.name:
                            offenders.append(str(py_file.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_nonisa_kinship_conflations_audit" in mod or any(
                        a.name == "_nonisa_kinship_conflations_audit"
                        for a in node.names
                    ):
                        offenders.append(str(py_file.relative_to(pkg_root)))
        assert offenders == []

    def test_zero_build_transforms_closure_coupling(self):
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, name
            assert not any(
                "_nonisa_kinship_conflations_audit" in p
                or "_expand_kinship" in p
                or "kinship.yml" in p
                for p in parts
            ), (name, [p for p in parts if "kinship" in p.lower()])

    def test_cache_hash_blast_radius_and_determinism(self):
        br = nka.measure_cache_hash_blast_radius()
        assert br["n_household_roster_countries"] == 37
        assert br["n_household_roster_wave_hashes"] == 142
        assert br["finalize_result_excluded"] is True
        assert br["kinship_in_build_transforms"] == []
        assert br["kinship_yml_edit_cache_hashes_moved"] == 0
        assert br["scoped_expand_kinship_edit_cache_hashes_moved"] == 0

        for cname in ("Timor-Leste", "Cambodia", "Guyana", "Azerbaijan", "Kosovo"):
            ctry = ll.Country(cname, preload_panel_ids=False)
            ch1 = ctry._table_cache_hash("household_roster", ctry.waves)
            ch2 = ctry._table_cache_hash("household_roster", ctry.waves)
            assert _HEX64_RE.match(ch1), (cname, ch1)
            assert ch1 == ch2
            for w in ctry.waves:
                wh1 = ctry[w]._input_hash("household_roster")
                wh2 = ctry[w]._input_hash("household_roster")
                assert _HEX64_RE.match(wh1), (cname, w, wh1)
                assert wh1 == wh2


@pytest.fixture(scope="module")
def held_audits() -> dict[str, dict]:
    """Load each held country's roster and raw source ONCE per test module."""
    return nka.audit_all_five_held_countries()


@pytest.mark.requires_s3
class TestGH1102NonISAHeldDataAudit:
    def test_timor_leste_2001_and_2007_08(self, held_audits):
        tl = held_audits["Timor-Leste"]
        assert tl["waves"] == ["2001", "2007-08"]
        assert tl["n_rows_total"] == 34113
        assert tl["n_rows_2001"] == 9113
        assert tl["n_hh_2001"] == 1800
        assert tl["n_rows_2007_08"] == 25000
        assert tl["n_hh_2007_08"] == 4477
        assert tl["explicit_other_relative_2001"] is True
        assert tl["explicit_non_relative_2001"] is False
        assert tl["explicit_other_relative_2007_08"] is True
        assert tl["explicit_non_relative_2007_08"] is False

        # Raw code cards
        c01 = dict(zip(tl["raw_code_card_2001"]["raw_code"], tl["raw_code_card_2001"]["n_raw"]))
        assert c01[3] == 4790  # child/adopted child
        assert c01[12] == 72   # other relative
        assert c01[16] == 11   # other
        assert 13 not in c01 and 15 not in c01

        c07 = dict(zip(tl["raw_code_card_2007_08"]["raw_code"], tl["raw_code_card_2007_08"]["n_raw"]))
        assert c07[3] == 13379  # Child
        assert c07[4] == 246    # Adopted/stepchild
        assert c07[13] == 207   # Other relative
        assert c07[14] == 16    # Servant
        assert c07[15] == 33    # Servant's relative
        assert c07[16] == 57    # Tenant or tenant's relative
        assert c07[17] == 17    # Other

        # Profiles
        assert tl["profiles"]["2007_08_adopted_stepchild"]["n_rows"] == 246
        assert tl["profiles"]["2007_08_adopted_stepchild"]["n_hh"] == 166
        assert tl["profiles"]["2007_08_adopted_stepchild"]["age_lt_18"] == 164
        assert tl["profiles"]["2001_other"]["n_rows"] == 11
        assert tl["profiles"]["2001_other"]["n_hh"] == 8
        assert tl["profiles"]["2007_08_other"]["n_rows"] == 17
        assert tl["profiles"]["2007_08_other"]["n_hh"] == 14
        assert tl["profiles"]["2007_08_other"]["age_lt_18"] == 8

        # Counterfactuals
        cf_as = tl["counterfactuals"]["adopted_stepchild_to_partial_null"]
        assert cf_as["n_rows_changed"] == 246
        assert cf_as["n_generation_changed"] == 0
        assert cf_as["n_distance_changed"] == 0
        assert cf_as["n_affinity_changed"] == 246
        assert cf_as["household_characteristics_invariant"] is True

        cf_oth = tl["counterfactuals"]["bare_other_to_full_null"]
        assert cf_oth["n_rows_changed"] == 28  # 11 (2001) + 17 (2007-08)
        assert cf_oth["n_generation_changed"] == 28
        assert cf_oth["n_distance_changed"] == 28
        assert cf_oth["n_affinity_changed"] == 28
        assert cf_oth["household_characteristics_invariant"] is True

        cf_both = tl["counterfactuals"]["both_adopted_stepchild_and_bare_other"]
        assert cf_both["n_rows_changed"] == 274
        assert cf_both["n_generation_changed"] == 28
        assert cf_both["n_distance_changed"] == 28
        assert cf_both["n_affinity_changed"] == 274
        assert cf_both["household_characteristics_invariant"] is True

    def test_cambodia_2019_20(self, held_audits):
        kh = held_audits["Cambodia"]
        assert kh["waves"] == ["2019-20"]
        assert kh["n_rows_total"] == 6351
        assert kh["n_hh_total"] == 1512
        assert kh["has_bare_other"] is False

        c19 = dict(zip(kh["raw_code_card"]["raw_code"], kh["raw_code_card"]["n_raw"]))
        assert c19[4.0] == 12   # Stepchild
        assert c19[5.0] == 9    # Adopted child/Foster child
        assert c19[13.0] == 41  # Other relatives
        assert c19[14.0] == 3   # Servant
        assert c19[15.0] == 2   # Other non-relative including boarder

        prof = kh["profiles"]["adopted_foster_child"]
        assert prof["n_rows"] == 9
        assert prof["n_hh"] == 8
        assert prof["sex_counts"] == {"F": 6, "M": 3}
        assert prof["age_lt_18"] == 6

        cf = kh["counterfactuals"]["adopted_foster_to_partial_null"]
        assert cf["n_rows_changed"] == 9
        assert cf["n_generation_changed"] == 0
        assert cf["n_distance_changed"] == 0
        assert cf["n_affinity_changed"] == 9
        assert cf["household_characteristics_invariant"] is True

        cf_b = kh["counterfactuals"]["non_relative_boarder_to_partial_null"]
        assert cf_b["n_rows_changed"] == 2
        assert cf_b["n_affinity_changed"] == 2
        assert cf_b["household_characteristics_invariant"] is True

    def test_guyana_1992_servant_employee_other_non_relative(self, held_audits):
        gy = held_audits["Guyana"]
        assert gy["waves"] == ["1992"]
        assert gy["n_rows_total"] == 7827
        assert gy["n_hh_total"] == 1789
        assert gy["has_bare_other"] is False

        c92 = dict(zip(gy["raw_code_card"]["raw_code"], gy["raw_code_card"]["n_raw"]))
        assert c92 == {
            1: 1786,
            2: 1177,
            3: 119,
            4: 54,
            5: 3469,
            6: 546,
            7: 136,
            8: 459,
            9: 81,
        }

        prof = gy["profiles"]["servant_employee_other_non_relative"]
        assert prof["n_rows"] == 81
        assert prof["n_hh"] == 55
        assert prof["sex_counts"] == {"M": 47, "F": 34}
        assert prof["age_lt_15"] == 30
        assert prof["age_lt_18"] == 43
        assert prof["age_summary"]["min"] == 2.0
        assert prof["age_summary"]["median"] == 16.0
        assert prof["age_bands"]["0-4"] == 5
        assert prof["age_bands"]["5-14"] == 25
        assert prof["hh_with_any_child_lt_15"] == 20
        assert prof["hh_only_children_lt_15"] == 14
        assert prof["hh_both_child_lt_15_and_adult_ge_18"] == 3
        assert prof["members_per_hh_dist"] == {1: 39, 2: 7, 3: 8, 4: 1}

        for key in ("code9_to_partial_null", "code9_to_unrelated"):
            cf = gy["counterfactuals"][key]
            assert cf["n_rows_changed"] == 81
            assert cf["n_hh_changed"] == 55
            assert cf["n_generation_changed"] == 0
            assert cf["n_distance_changed"] == 0
            assert cf["n_affinity_changed"] == 81
            assert cf["household_characteristics_invariant"] is True

    def test_azerbaijan_1995_bare_other(self, held_audits):
        az = held_audits["Azerbaijan"]
        assert az["waves"] == ["1995"]
        assert az["n_rows_total"] == 10012
        assert az["n_hh_total"] == 2016
        assert az["explicit_other_relative"] is True
        assert az["explicit_not_related"] is True
        assert az["explicit_lodger"] is True
        assert az["has_inlaw_codes"] is False

        c95 = {
            (None if pd.isna(k) else int(k)): int(v)
            for k, v in zip(az["raw_code_card"]["raw_code"], az["raw_code_card"]["n_raw"])
        }
        assert c95[11] == 627  # Other relative
        assert c95[12] == 1    # Not related
        assert c95[13] == 3    # Lodger
        assert c95[14] == 9    # Other
        assert c95[None] == 1  # NaN

        prof = az["profiles"]["other"]
        assert prof["n_rows"] == 9
        assert prof["n_hh"] == 8
        assert prof["sex_counts"] == {"F": 8, "M": 1}
        assert prof["age_lt_18"] == 0
        assert prof["age_diff_vs_head_bands"]["child_gen_lt_minus15"] == 7
        assert prof["age_diff_vs_head_bands"]["parent_gen_gt_15"] == 2

        for key in ("bare_other_to_full_null_global", "bare_other_to_full_null_scoped"):
            cf = az["counterfactuals"][key]
            assert cf["n_rows_changed"] == 9
            assert cf["n_hh_changed"] == 8
            assert cf["n_generation_changed"] == 9
            assert cf["n_distance_changed"] == 9
            assert cf["n_affinity_changed"] == 9
            assert cf["household_characteristics_invariant"] is True

    def test_kosovo_2000_bare_other_and_gh1103_truncation(self, held_audits):
        ks = held_audits["Kosovo"]
        assert ks["waves"] == ["2000"]
        assert ks["n_rows_total"] == 17917
        assert ks["n_hh_total"] == 2880
        assert ks["explicit_other_relative"] is True
        assert ks["explicit_non_relative"] is False

        trunc = ks["gh1103_truncation_table"].set_index("raw_code")
        assert int(trunc.loc[3, "n_rows"]) == 7646
        assert int(trunc.loc[8, "n_rows"]) == 971   # Son/Daughter-in-law -> Son/Daug
        assert int(trunc.loc[6, "n_rows"]) == 623
        assert int(trunc.loc[11, "n_rows"]) == 22   # Father/Mother-in-law -> Father/M
        assert int(trunc.loc[9, "n_rows"]) == 187   # Brother/Sister-in-law -> Brother/
        assert int(trunc.loc[5, "n_rows"]) == 455   # Niece/Nephew -> Niece/Ne (Distance=2)
        assert int(trunc.loc[12, "n_rows"]) == 71   # Other relative -> Other re ([0,0,unrelated])
        assert int(trunc.loc[14, "n_rows"]) == 1    # Tenant
        assert int(trunc.loc[15, "n_rows"]) == 12   # Other
        assert 13 not in trunc.index                # Servant (0 observed)
        assert trunc.index.is_unique
        assert int(trunc["n_rows"].sum()) == ks["n_rows_total"]
        assert set(trunc.index) == set(range(1, 16)) - {13}
        assert ks["explicit_servant_in_card_observed"] == 0
        assert ks["explicit_tenant_observed"] == 1

        historical = trunc.loc[trunc["historical_tuple_error"]]
        assert historical["historical_tuple"].to_dict() == {
            5: (-1, 2, "consanguineal"),
            8: (-1, 0, "consanguineal"),
            9: (0, 1, "consanguineal"),
            11: (1, 0, "consanguineal"),
            12: (0, 0, "unrelated"),
        }
        assert ks["gh1103_n_rows_historically_corrupted"] == 971 + 22 + 187 + 455 + 71
        assert ks["gh1103_n_rows_historically_corrupted"] == 1706
        assert ks["gh1103_n_rows_current_mismatches"] == 0
        assert not trunc["current_mismatch"].any()
        assert trunc["served_label"].equals(trunc["intended_label"])
        assert trunc["served_tuple"].equals(trunc["intended_tuple"])
        assert trunc["historical_intended_tuple"].equals(trunc["intended_tuple"])
        assert trunc.loc[[5, 8, 9, 11, 12, 15], "served_tuple"].to_dict() == {
            5: (-1, 1, "consanguineal"),
            8: (-1, 0, "affinal"),
            9: (0, 1, "affinal"),
            11: (1, 0, "affinal"),
            12: (None, None, "consanguineal"),
            15: (0, 0, "unrelated"),
        }
        assert trunc.loc[12, "served_label"] == "Other relative"
        assert ks["profiles"]["other_relative_code12"]["n_rows"] == 71
        assert trunc.loc[15, "served_label"] == "Other"
        assert ks["profiles"]["tenant"]["n_rows"] == 1
        assert set(trunc.columns).isdisjoint({"t", "v", "i", "pid"})
        assert isinstance(nka.load_held_raw_relationship("Kosovo", "2000").index, pd.RangeIndex)

        prof = ks["profiles"]["other"]
        assert prof["n_rows"] == 12
        assert prof["n_hh"] == 9
        assert prof["sex_counts"] == {"F": 8, "M": 4}
        assert prof["age_lt_18"] == 3
        assert prof["age_diff_vs_head_bands"]["child_gen_lt_minus15"] == 9
        assert prof["age_diff_vs_head_bands"]["parent_gen_gt_15"] == 3

        for key in ("bare_other_to_full_null_global", "bare_other_to_full_null_scoped"):
            cf = ks["counterfactuals"][key]
            assert cf["n_rows_changed"] == 12
            assert cf["n_hh_changed"] == 9
            assert cf["n_generation_changed"] == 12
            assert cf["n_distance_changed"] == 12
            assert cf["n_affinity_changed"] == 12
            assert cf["household_characteristics_invariant"] is True

    def test_total_held_bare_other_rows_match_gh1102_arithmetic(self, held_audits):
        total_held_bare_other = (
            held_audits["Timor-Leste"]["profiles"]["2001_other"]["n_rows"]
            + held_audits["Timor-Leste"]["profiles"]["2007_08_other"]["n_rows"]
            + held_audits["Azerbaijan"]["profiles"]["other"]["n_rows"]
            + held_audits["Kosovo"]["profiles"]["other"]["n_rows"]
        )
        # 11 + 17 + 9 + 12 = 49 (leaving 30 in PR #1891's Malawi 2004-05 + Uganda 2005-06
        # to reconcile with GH #1102's 79-person corpus total).
        assert total_held_bare_other == 49
