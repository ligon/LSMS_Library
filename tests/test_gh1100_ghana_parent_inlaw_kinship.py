"""Pre-ruling diagnostic & GH #797 kinship simulation tests for GH #1100.

Offline tests exercise synthetic frames without touching L1/S3 data or real
household identifiers, and verify AST isolation, ``_BUILD_TRANSFORMS`` closure
decoupling, and deterministic 64-hex zero-hash-coupling without hardcoding
cache-hash digests.  ``TestHeldData`` verifies all 7 ``GhanaLSS`` waves and
all 3 ``GhanaSPS`` waves against held L1 sources and served rosters.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _ghana_parent_inlaw_kinship_audit as audit
from lsms_library import country as country_mod

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _synthetic_glss_pre_finalize() -> pd.DataFrame:
    """Synthetic multi-wave pre-finalize roster covering all GLSS parent forms."""
    rows = [
        # GLSS1/2 separate Parent and Father/mother in-law
        ("1987-88", "syn_h1", "1", "Parent"),
        ("1987-88", "syn_h1", "2", "Father/mother in-law"),
        ("1988-89", "syn_h2", "1", "Parent"),
        ("1988-89", "syn_h2", "2", "Father/mother in-law"),
        # GLSS3/4 blood-only Father/mother
        ("1991-92", "syn_h3", "1", "Father/mother"),
        ("1998-99", "syn_h4", "1", "Father/mother"),
        # GLSS5-7 conflated parent/parent-in-law spellings
        ("2005-06", "syn_h5", "1", "Parent/Parentlaw"),
        ("2012-13", "syn_h6", "1", "Parent/Parentlaw"),
        ("2016-17", "syn_h7", "1", "Parent/Parent-In-Law"),
        # Non-parent control row
        ("2016-17", "syn_h7", "2", "Head"),
    ]
    idx = pd.MultiIndex.from_tuples(
        [(t, i, pid) for t, i, pid, _ in rows], names=["t", "i", "pid"]
    )
    return pd.DataFrame({"Relationship": [r[3] for r in rows]}, index=idx)


def _synthetic_gsps_pre_finalize() -> pd.DataFrame:
    """Synthetic 3-wave pre-finalize roster covering all GhanaSPS parent forms."""
    rows = [
        ("2009-10", "syn_s1", "1", "Parent/Parent-in-Law"),
        ("2013-14", "syn_s2", "1", "Parent or parent-in-law"),
        ("2013-14", "syn_s2", "2", pd.NA),
        ("2017-18", "syn_s3", "1", "Parent/Parent-in-law"),
        ("2017-18", "syn_s3", "2", "Head"),
    ]
    idx = pd.MultiIndex.from_tuples(
        [(t, i, pid) for t, i, pid, _ in rows], names=["t", "i", "pid"]
    )
    return pd.DataFrame({"Relationship": [r[3] for r in rows]}, index=idx)


def _synthetic_raw_parent_pid_frame() -> pd.DataFrame:
    """Synthetic raw roster covering all five parent-PID disambiguation cases."""
    return pd.DataFrame(
        [
            # HH 1: head's biological parent (pid 3 == head's fid 3)
            {"hh": "syn_1", "pid": 1, "rel": 1, "fid": 3, "mid": pd.NA, "mar": "Married"},
            {"hh": "syn_1", "pid": 2, "rel": 2, "fid": pd.NA, "mid": pd.NA, "mar": "Married"},
            {"hh": "syn_1", "pid": 3, "rel": 5, "fid": pd.NA, "mid": pd.NA, "mar": "Widowed"},
            # HH 2: spouse's biological parent (pid 3 == spouse's mid 3) -> affinal in-law
            {"hh": "syn_2", "pid": 1, "rel": 1, "fid": pd.NA, "mid": pd.NA, "mar": "Married"},
            {"hh": "syn_2", "pid": 2, "rel": 2, "fid": pd.NA, "mid": 3, "mar": "Married"},
            {"hh": "syn_2", "pid": 3, "rel": 5, "fid": pd.NA, "mid": pd.NA, "mar": "Widowed"},
            # HH 3: both head and spouse point to pid 3 (recording ambiguity)
            {"hh": "syn_3", "pid": 1, "rel": 1, "fid": 3, "mid": pd.NA, "mar": "Married"},
            {"hh": "syn_3", "pid": 2, "rel": 2, "fid": 3, "mid": pd.NA, "mar": "Married"},
            {"hh": "syn_3", "pid": 3, "rel": 5, "fid": pd.NA, "mid": pd.NA, "mar": "Widowed"},
            # HH 4: unmatched parent PID with spouse present
            {"hh": "syn_4", "pid": 1, "rel": 1, "fid": pd.NA, "mid": pd.NA, "mar": "Married"},
            {"hh": "syn_4", "pid": 2, "rel": 2, "fid": pd.NA, "mid": pd.NA, "mar": "Married"},
            {"hh": "syn_4", "pid": 3, "rel": 5, "fid": pd.NA, "mid": pd.NA, "mar": "Widowed"},
            # HH 5: unmatched parent PID, no spouse in HH, head is Widowed
            {"hh": "syn_5", "pid": 1, "rel": 1, "fid": pd.NA, "mid": pd.NA, "mar": "Widowed"},
            {"hh": "syn_5", "pid": 2, "rel": 5, "fid": pd.NA, "mid": pd.NA, "mar": "Widowed"},
        ]
    )


def test_expand_kinship_with_overrides_maps_parent_or_inlaw_to_null_affinity():
    """Proposed Preferred Label 'Parent/parent-in-law' -> [1, 0, <NA>] without mutating cache."""
    before_kin = dict(country_mod._load_kinship_map())
    assert audit.PROPOSED_KINSHIP_KEY not in before_kin

    df = pd.DataFrame(
        {"Relationship": [audit.PROPOSED_PREFERRED_LABEL, "Parent", "Parent-in-law", "Head"]},
        index=pd.Index(["p1", "p2", "p3", "p4"], name="pid"),
    )
    before_df = df.copy(deep=True)
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        out = audit.expand_kinship_with_overrides(
            df,
            kinship_overrides={audit.PROPOSED_KINSHIP_KEY: audit.PROPOSED_KINSHIP_TUPLE},
        )

    pd.testing.assert_frame_equal(df, before_df)
    assert dict(country_mod._load_kinship_map()) == before_kin
    assert str(out["Generation"].dtype) == "Int64"
    assert str(out["Distance"].dtype) == "Int64"
    assert str(out["Affinity"].dtype).startswith("string")

    assert int(out.loc["p1", "Generation"]) == 1
    assert int(out.loc["p1", "Distance"]) == 0
    assert pd.isna(out.loc["p1", "Affinity"])
    assert out.loc["p1", "Relationship"] == audit.PROPOSED_PREFERRED_LABEL

    assert (int(out.loc["p2", "Generation"]), int(out.loc["p2", "Distance"]), out.loc["p2", "Affinity"]) == (
        1,
        0,
        "consanguineal",
    )
    assert (int(out.loc["p3", "Generation"]), int(out.loc["p3", "Distance"]), out.loc["p3", "Affinity"]) == (
        1,
        0,
        "affinal",
    )


def test_real_country_relationship_tables_resolve_key_column_and_are_not_mutated():
    """Verify _categorical_key_column resolves 'Original Label' on both Ghana countries."""
    for cname in ("GhanaLSS", "GhanaSPS"):
        c = ll.Country(cname)
        tbl = c.categorical_mapping["relationship"]
        before = tbl.copy(deep=True)
        assert country_mod._categorical_key_column(tbl) == "Original Label"
        for opt in ("baseline", "option_a", "option_b1", "option_b2"):
            built = audit.build_ruling_relationship_table(tbl, option=opt, country=cname)
            assert country_mod._categorical_key_column(built) == "Original Label"
        pd.testing.assert_frame_equal(tbl, before)


def test_gh797_preferred_and_comparable_simulation_options_on_synthetic_glss():
    """Simulate Baseline vs Option A vs Option B1 vs Option B2 across GLSS1-7 synthetic forms."""
    glss_tbl = ll.Country("GhanaLSS").categorical_mapping["relationship"]
    pre = _synthetic_glss_pre_finalize()
    before_pre = pre.copy(deep=True)

    sim = audit.summarize_kinship_simulation(pre, glss_tbl, country="GhanaLSS")
    pd.testing.assert_frame_equal(pre, before_pre)
    comp = audit.summarize_option_comparison(sim).set_index(["option", "variant"])

    # 9 parent-family rows in synthetic GLSS: 4 blood Parent (GLSS1-4), 2 in-law (GLSS1-2), 3 conflated (GLSS5-7)
    assert comp.loc[("baseline", "Preferred"), "n_parent_consanguineal"] == 7
    assert comp.loc[("baseline", "Preferred"), "n_parent_inlaw_affinal"] == 2
    assert comp.loc[("baseline", "Preferred"), "n_parent_or_inlaw_null_affinity"] == 0

    assert comp.loc[("baseline", "Comparable"), "n_parent_consanguineal"] == 9
    assert comp.loc[("baseline", "Comparable"), "n_distinct_parent_labels"] == 1

    # Option A: fixes all 3 conflated rows on Preferred; Comparable stays unified 'Parent' -> consanguineal
    assert comp.loc[("option_a", "Preferred"), "n_parent_consanguineal"] == 4
    assert comp.loc[("option_a", "Preferred"), "n_parent_inlaw_affinal"] == 2
    assert comp.loc[("option_a", "Preferred"), "n_parent_or_inlaw_null_affinity"] == 3
    assert comp.loc[("option_a", "Comparable"), "n_parent_consanguineal"] == 9
    assert comp.loc[("option_a", "Comparable"), "n_parent_or_inlaw_null_affinity"] == 0
    assert comp.loc[("option_a", "Comparable"), "n_distinct_parent_labels"] == 1

    # Option B1: splits Comparable into 2 labels (Parent for GLSS1-4 blood vs Parent/parent-in-law for rest)
    assert comp.loc[("option_b1", "Comparable"), "n_parent_consanguineal"] == 4
    assert comp.loc[("option_b1", "Comparable"), "n_parent_or_inlaw_null_affinity"] == 5
    assert comp.loc[("option_b1", "Comparable"), "n_distinct_parent_labels"] == 2

    # Option B2: unifies ALL 9 parent-family rows in Comparable onto 'Parent/parent-in-law' -> Affinity <NA>
    assert comp.loc[("option_b2", "Preferred"), "n_parent_consanguineal"] == 4
    assert comp.loc[("option_b2", "Preferred"), "n_parent_inlaw_affinal"] == 2
    assert comp.loc[("option_b2", "Preferred"), "n_parent_or_inlaw_null_affinity"] == 3
    assert comp.loc[("option_b2", "Comparable"), "n_parent_consanguineal"] == 0
    assert comp.loc[("option_b2", "Comparable"), "n_parent_or_inlaw_null_affinity"] == 9
    assert comp.loc[("option_b2", "Comparable"), "n_distinct_parent_labels"] == 1


def test_gh797_preferred_and_comparable_simulation_options_on_synthetic_gsps():
    """Simulate Baseline vs Option A vs Option B1/B2 on GhanaSPS 3-wave synthetic spellings."""
    gsps_tbl = ll.Country("GhanaSPS").categorical_mapping["relationship"]
    pre = _synthetic_gsps_pre_finalize()
    sim = audit.summarize_kinship_simulation(pre, gsps_tbl, country="GhanaSPS")
    comp = audit.summarize_option_comparison(sim).set_index(["option", "variant"])

    assert comp.loc[("baseline", "Preferred"), "n_parent_consanguineal"] == 3
    assert comp.loc[("option_a", "Preferred"), "n_parent_or_inlaw_null_affinity"] == 3
    assert comp.loc[("option_a", "Comparable"), "n_parent_consanguineal"] == 3
    assert comp.loc[("option_b1", "Comparable"), "n_parent_or_inlaw_null_affinity"] == 3
    assert comp.loc[("option_b2", "Comparable"), "n_parent_or_inlaw_null_affinity"] == 3


def test_classify_parent_pid_disambiguation_synthetic_and_non_mutating():
    raw = _synthetic_raw_parent_pid_frame()
    before = raw.copy(deep=True)
    res = audit.classify_parent_pid_disambiguation(
        raw,
        hh_cols=("hh",),
        pid_col="pid",
        rel_col="rel",
        parent_code=5,
        fid_col="fid",
        mid_col="mid",
        marital_col="mar",
    )
    pd.testing.assert_frame_equal(raw, before)

    assert res["n_parent_code_rows"] == 5
    assert res["head_blood_parent_by_pid"] == 1
    assert res["spouse_blood_parent_by_pid"] == 1
    assert res["both_head_and_spouse_parent_pid"] == 1
    assert res["unmatched_pid_with_spouse_present"] == 1
    assert res["unmatched_pid_no_spouse_in_hh"] == 1
    assert res["n_unresolved_by_parent_pid"] == 3
    assert res["unmatched_no_spouse_head_marital"] == {"Widowed": 1}
    assert "syn_1" not in str(res)


def test_structural_guard_distributive_blindspot_on_repeated_stem_parent_key():
    """Document that test_kinship_affinity_conflation._mixes_blood_and_in_law misses 'Parent/Parent-In-Law'."""
    from tests.test_kinship_affinity_conflation import _mixes_blood_and_in_law

    assert _mixes_blood_and_in_law(audit.PROPOSED_KINSHIP_KEY) is False
    assert _mixes_blood_and_in_law("Parent Or Parent-In-Law") is False


def test_unimported_ast_isolation_and_zero_build_transform_closure_coupling():
    """Audit module is never imported by lsms_library runtime or referenced in _BUILD_TRANSFORMS."""
    pkg_root = Path(ll.__file__).resolve().parent
    audit_path = pkg_root / "_ghana_parent_inlaw_kinship_audit.py"
    assert audit_path.exists()

    offenders: list[str] = []
    for py_path in sorted(pkg_root.rglob("*.py")):
        if py_path.resolve() == audit_path.resolve():
            continue
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if "_ghana_parent_inlaw_kinship_audit" in alias.name:
                        offenders.append(f"{py_path.relative_to(pkg_root)}: import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if "_ghana_parent_inlaw_kinship_audit" in mod or any(
                    "_ghana_parent_inlaw_kinship_audit" in a.name for a in node.names
                ):
                    offenders.append(f"{py_path.relative_to(pkg_root)}: from {mod}")
    assert offenders == [], offenders

    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        assert not any("_ghana_parent_inlaw_kinship_audit" in str(p) for p in parts), name


def test_deterministic_64_hex_cache_hashes_untouched_by_offline_audit():
    """Country._table_cache_hash and Wave._input_hash are valid deterministic 64-hex digests."""
    before: dict[tuple[str, str], str] = {}
    for cname in ("GhanaLSS", "GhanaSPS"):
        c = ll.Country(cname)
        h_hr = c._table_cache_hash("household_roster", c.waves)
        assert _HEX64_RE.fullmatch(h_hr), (cname, h_hr)
        before[(cname, "country:household_roster")] = h_hr
        for w in c.waves:
            wh = c[w]._input_hash("household_roster")
            assert _HEX64_RE.fullmatch(wh), (cname, w, wh)
            before[(cname, f"wave:{w}:household_roster")] = wh

    # Run offline simulation helpers and assert every hash is identical afterwards.
    glss_tbl = ll.Country("GhanaLSS").categorical_mapping["relationship"]
    audit.summarize_kinship_simulation(_synthetic_glss_pre_finalize(), glss_tbl, country="GhanaLSS")

    for cname in ("GhanaLSS", "GhanaSPS"):
        c = ll.Country(cname)
        assert c._table_cache_hash("household_roster", c.waves) == before[(cname, "country:household_roster")]
        for w in c.waves:
            assert c[w]._input_hash("household_roster") == before[(cname, f"wave:{w}:household_roster")]


# ---------------------------------------------------------------------------
# Held-data tests (GhanaLSS 7 waves + GhanaSPS 3 waves)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def held_ten_wave_audit():
    return audit.audit_ten_wave_served_and_simulated()


@pytest.mark.requires_s3
class TestHeldData:
    def test_raw_ten_wave_counts_pin_glss1_4_separate_and_2962_conflated(self):
        raw = audit.audit_raw_wave_relationships()
        confl = raw.loc[raw["parent_role"] == "conflated_parent_or_inlaw"]
        confl_map = {
            (r["country"], r["wave"]): int(r["n"]) for _, r in confl.iterrows()
        }
        assert confl_map == {
            ("GhanaLSS", "2005-06"): 466,
            ("GhanaLSS", "2012-13"): 897,
            ("GhanaLSS", "2016-17"): 1094,
            ("GhanaSPS", "2009-10"): 208,
            ("GhanaSPS", "2013-14"): 132,
            ("GhanaSPS", "2017-18"): 165,
        }
        assert sum(v for (c, _w), v in confl_map.items() if c == "GhanaLSS") == 2457
        assert sum(v for (c, _w), v in confl_map.items() if c == "GhanaSPS") == 505
        assert sum(confl_map.values()) == 2962

        # GLSS1-4 separate blood-parent and GLSS1-2 separate parent-in-law counts
        blood = raw.loc[raw["parent_role"] == "separate_blood_parent"]
        blood_map = {(r["country"], r["wave"]): int(r["n"]) for _, r in blood.iterrows()}
        assert blood_map == {
            ("GhanaLSS", "1987-88"): 186,
            ("GhanaLSS", "1988-89"): 174,
            ("GhanaLSS", "1991-92"): 262,
            ("GhanaLSS", "1998-99"): 369,
        }
        assert sum(blood_map.values()) == 991

        inlaw = raw.loc[raw["parent_role"] == "separate_parent_inlaw"]
        inlaw_map = {(r["country"], r["wave"]): int(r["n"]) for _, r in inlaw.iterrows()}
        assert inlaw_map == {
            ("GhanaLSS", "1987-88"): 14,
            ("GhanaLSS", "1988-89"): 16,
        }
        assert sum(inlaw_map.values()) == 30

        # GhanaSPS 2013-14 carries 7 genuinely missing relationship rows
        miss = raw.loc[raw["parent_role"] == "missing"]
        assert len(miss) == 1
        assert (miss.iloc[0]["country"], miss.iloc[0]["wave"], int(miss.iloc[0]["n"])) == (
            "GhanaSPS",
            "2013-14",
            7,
        )

    def test_ten_wave_simulation_totals_for_baseline_option_a_b1_b2(self, held_ten_wave_audit):
        res = held_ten_wave_audit
        assert res["total_roster_rows"] == 246594 + 54251
        assert res["ghanalss_conflated_total"] == 2457
        assert res["ghanasps_conflated_total"] == 505
        assert res["combined_conflated_total"] == 2962

        opt = res["option_summary"].set_index(["option", "variant"])

        # Total parent-family rows across 10 waves = 991 (GLSS1-4 blood) + 30 (GLSS1-2 in-law) + 2,962 (conflated) = 3,983
        for idx_key in opt.index:
            assert int(opt.loc[idx_key, "total_parent_family_rows"]) == 3983

        # Baseline: 991 + 2,962 = 3,953 served as Parent [1, 0, consanguineal]; 30 as Parent-in-law [1, 0, affinal]
        assert int(opt.loc[("baseline", "Preferred"), "n_parent_consanguineal"]) == 3953
        assert int(opt.loc[("baseline", "Preferred"), "n_parent_inlaw_affinal"]) == 30
        assert int(opt.loc[("baseline", "Preferred"), "n_parent_or_inlaw_null_affinity"]) == 0
        assert int(opt.loc[("baseline", "Comparable"), "n_parent_consanguineal"]) == 3983

        # Option A: fixes all 2,962 conflated rows on Preferred; Comparable pools all 3,983 to Parent -> consanguineal
        assert int(opt.loc[("option_a", "Preferred"), "n_parent_consanguineal"]) == 991
        assert int(opt.loc[("option_a", "Preferred"), "n_parent_inlaw_affinal"]) == 30
        assert int(opt.loc[("option_a", "Preferred"), "n_parent_or_inlaw_null_affinity"]) == 2962
        assert int(opt.loc[("option_a", "Comparable"), "n_parent_consanguineal"]) == 3983
        assert int(opt.loc[("option_a", "Comparable"), "n_parent_or_inlaw_null_affinity"]) == 0
        assert int(opt.loc[("option_a", "Comparable"), "n_distinct_parent_labels"]) == 1

        # Option B1: splits Comparable into 2 labels (991 GLSS1-4 Parent vs 2,992 Parent/parent-in-law)
        assert int(opt.loc[("option_b1", "Comparable"), "n_parent_consanguineal"]) == 991
        assert int(opt.loc[("option_b1", "Comparable"), "n_parent_or_inlaw_null_affinity"]) == 2992
        assert int(opt.loc[("option_b1", "Comparable"), "n_distinct_parent_labels"]) == 2

        # Option B2: unifies all 3,983 parent-family rows under Comparable='Parent/parent-in-law' -> Affinity <NA>
        assert int(opt.loc[("option_b2", "Preferred"), "n_parent_consanguineal"]) == 991
        assert int(opt.loc[("option_b2", "Preferred"), "n_parent_inlaw_affinal"]) == 30
        assert int(opt.loc[("option_b2", "Preferred"), "n_parent_or_inlaw_null_affinity"]) == 2962
        assert int(opt.loc[("option_b2", "Comparable"), "n_parent_consanguineal"]) == 0
        assert int(opt.loc[("option_b2", "Comparable"), "n_parent_or_inlaw_null_affinity"]) == 3983
        assert int(opt.loc[("option_b2", "Comparable"), "n_distinct_parent_labels"]) == 1

    def test_parent_pid_disambiguation_proves_affinal_mix_and_unresolved_share(self):
        pid_df = audit.audit_parent_pid_disambiguation_all_waves()
        by_wave = pid_df.set_index(["country", "wave"])

        # GLSS4 control (separate blood-only code 5): zero spouse blood parents
        assert int(by_wave.loc[("GhanaLSS", "1998-99"), "n_parent_code_rows"]) == 369
        assert int(by_wave.loc[("GhanaLSS", "1998-99"), "spouse_blood_parent_by_pid"]) == 0

        # Conflated 6-wave totals (n = 2,962)
        confl = pid_df.loc[pid_df["is_conflated_wave"]]
        assert int(confl["n_parent_code_rows"].sum()) == 2962
        assert int(confl["head_blood_parent_by_pid"].sum()) == 2338
        assert int(confl["spouse_blood_parent_by_pid"].sum()) == 116
        assert int(confl["both_head_and_spouse_parent_pid"].sum()) == 7
        assert int(confl["unmatched_pid_with_spouse_present"].sum()) == 279
        assert int(confl["unmatched_pid_no_spouse_in_hh"].sum()) == 222
        assert int(confl["n_unresolved_by_parent_pid"].sum()) == 508

    def test_served_rosters_and_feature_match_current_baseline_kinship(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            gsps_df = ll.Country("GhanaSPS").household_roster()
            glss_df = ll.Country("GhanaLSS").household_roster()
            feat_df = ll.Feature("household_roster")(["GhanaLSS", "GhanaSPS"])

        assert len(gsps_df) == 54251
        assert len(glss_df) == 246594

        # Baseline currently serves all 2,962 conflated rows as Parent [1, 0, consanguineal]
        gsps_parent = gsps_df.loc[gsps_df["Relationship"] == "Parent"]
        assert len(gsps_parent) == 505
        assert (gsps_parent["Affinity"] == "consanguineal").all()

        glss_parent = glss_df.loc[glss_df["Relationship"] == "Parent"]
        assert len(glss_parent) == 991 + 2457
        assert (glss_parent["Affinity"] == "consanguineal").all()
        glss_inlaw = glss_df.loc[glss_df["Relationship"] == "Parent-in-law"]
        assert len(glss_inlaw) == 30
        assert (glss_inlaw["Affinity"] == "affinal").all()

        # Feature always includes GhanaSPS; when GhanaLSS sample() has full L1 access,
        # Feature includes both countries (300,845 rows) with all 3,953 Parent rows.
        feat_countries = set(feat_df.index.get_level_values("country").unique().tolist())
        assert "GhanaSPS" in feat_countries
        feat_gsps = feat_df.xs("GhanaSPS", level="country")
        assert len(feat_gsps) == 54251
        assert int((feat_gsps["Relationship"] == "Parent").sum()) == 505
        if "GhanaLSS" in feat_countries:
            assert len(feat_df) == 246594 + 54251
            assert int((feat_df["Relationship"] == "Parent").sum()) == 3953
