"""Diagnostic & regression suite for GH #1101 (GhanaLSS GLSS3/4 code 6 kinship
and Comparable-view interaction under GH #797 finalize order).

Three test blocks:
  1. **Offline synthetic unit tests** (no S3 / no held blobs):
     - Pins the post-GH #797 finalize order (``_apply_categorical_mappings``
       BEFORE ``_expand_kinship``) via both real ``Country._finalize_result`` on
       a synthetic country stand-in and the audit simulator.
     - Proves scalar ``labels='Comparable'`` routes to ``j`` only (no-op on
       ``household_roster``) while ``labels={'Relationship': 'Comparable'}``
       selects ``Comparable Label``.
     - Proves the GH #1101 Comparable-view snap-back under Option A: decoding
       GLSS3/4 code 6 to a ``[null, null, null]`` label makes ``Affinity = <NA>``
       in ``Preferred`` but mapping it back to ``Comparable Label = 'Other relative'``
       causes ``_expand_kinship`` to re-expand it back to ``'consanguineal'``!
     - Proves Option B/C/D honest-Comparable behavior and ``_categorical_key_column``
       delegation.
  2. **Offline zero-coupling & hygiene structural proofs**:
     - AST scan verifying ``_ghanalss_glss34_code6_kinship_audit`` is unimported
       by the runtime library and GhanaLSS build scripts, and uses sanctioned IO
       only (no ``pyreadstat`` / ``read_stata`` / ``read_parquet``).
     - ``_build_registry._BUILD_TRANSFORMS`` closure check proving zero
       cache-hash coupling.
     - Deterministic 64-hex ``GhanaLSS`` cache-hash verification (zero hardcoded
       64-char hex digests).
  3. **Held-data 7-wave integration assertions** (``@pytest.mark.requires_s3``):
     - Pins exact raw counts across all 7 waves (including GLSS3 code 6 = 1,211,
       GLSS4 code 6 = 1,766, sum = 2,977; GLSS1/2 code 11 = 560 + 685 = 1,245;
       GLSS5/6/7 code 7 = 2,209 + 3,896 + 3,531 = 9,636; GLSS5/6/7 code 5 =
       466 + 897 + 1,094 = 2,457).
     - Pins unlabelled ``S1.DTA`` / ``SEC1.DTA`` vs embedded Stata value labels
       on GLSS5-7.
     - Pins real served ``Preferred`` / ``Comparable`` parity, counterfactual
       scenario totals, and 22/22 GhanaLSS wave-hash blast radius.
"""
from __future__ import annotations

import ast
import re
import warnings
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library
from lsms_library import _build_registry
from lsms_library._ghanalss_glss34_code6_kinship_audit import (
    CANDIDATE_LABEL_EXISTING_KEY,
    CANDIDATE_LABEL_PAREN,
    EXPECTED_GLSS34_CODE6_COUNTS,
    GHANALSS_WAVES,
    GLSS67_MANUAL_INLAW_EXCERPT,
    WAVE_QUESTIONNAIRE_CODE_LISTS,
    audit_comparable_affinity_reclassifications,
    audit_ghanalss_glss34_code6_kinship,
    build_relationship_replace_dict,
    simulate_finalize_kinship,
    simulate_policy_scenarios,
)
from lsms_library.country import Country as _CountryCls
from lsms_library.country import _load_kinship_map, _split_labels_arg
from lsms_library.local_tools import CATEGORICAL_KEY_ATTR

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_PKG_ROOT = Path(lsms_library.__file__).resolve().parent


# ---------------------------------------------------------------------------
# Helpers for offline synthetic tests (zero held microdata / zero real HH IDs)
# ---------------------------------------------------------------------------


def _fake_country(cat_maps: dict[str, pd.DataFrame], name: str = "SynthGhana"):
    fake = SimpleNamespace(name=name, categorical_mapping=cat_maps)
    fake._apply_categorical_mappings = _CountryCls._apply_categorical_mappings.__get__(fake)
    fake._augment_index_from_related_tables = lambda df, scheme_entry, wave: df
    fake.data_scheme = []
    fake._updated_ids_cache = None
    fake._finalize_result = _CountryCls._finalize_result.__get__(fake)
    return fake


def _ghana_like_relationship_table() -> pd.DataFrame:
    """Minimal GhanaLSS-faithful ``#+name: relationship`` mapping table."""
    return pd.DataFrame(
        {
            "Original Label": [
                "Wife/husband",
                "Son/daughter",
                "Father/mother",
                "Parent/Parentlaw",
                "Parent/Parent-In-Law",
                "Father/mother in-law",
                "Son/daughter in-law",
                "Son/Daughterlaw",
                "Son/Daughter-In-Law",
                "Brother/sister in-law",
                "Sibling",
                "Niece/nephew",
                "Other Relative",
                "Adopted Child",
                "Adopted / Foster/ Step Child",
                "Others not related",
                "Tenant",
                "Househelp",
            ],
            "Preferred Label": [
                "Spouse",
                "Child",
                "Parent",
                "Parent",
                "Parent",
                "Parent-in-law",
                "Child-in-law",
                "Child-in-law",
                "Child-in-law",
                "Sibling-in-law",
                "Sibling",
                "Niece/nephew",
                "Other relative",
                "Adopted/foster/stepchild",
                "Adopted/foster/stepchild",
                "Non-relative",
                "Tenant",
                "Servant",
            ],
            "Comparable Label": [
                "Spouse",
                "Child",
                "Parent",
                "Parent",
                "Parent",
                "Parent",
                "Other relative",
                "Other relative",
                "Other relative",
                "Other relative",
                "Other relative",
                "Other relative",
                "Other relative",
                "Child",
                "Child",
                "Non-relative",
                "Non-relative",
                "Servant",
            ],
        }
    )


def _synthetic_seven_wave_raw_roster() -> pd.DataFrame:
    """Synthetic 7-wave pre-finalize roster mirroring GLSS1-7 code structure."""
    records = [
        # GLSS1 (1987-88): code 11 decoded 'Other relative', separate sibling/in-laws
        ("1987-88", "s1", "Head"),
        ("1987-88", "s2", "Sibling"),
        ("1987-88", "s3", "Brother/sister in-law"),
        ("1987-88", "s4", "Father/mother in-law"),
        ("1987-88", "s5", "Other relative"),
        # GLSS2 (1988-89)
        ("1988-89", "s1", "Head"),
        ("1988-89", "s2", "Other relative"),
        ("1988-89", "s3", "Tenant"),
        # GLSS3 (1991-92): code 6 decoded 'Other relative' today
        ("1991-92", "s1", "Head"),
        ("1991-92", "s2", "Wife/husband"),
        ("1991-92", "s3", "Other relative"),
        ("1991-92", "s4", "Other relative"),
        # GLSS4 (1998-99): code 6 decoded 'Other relative' today
        ("1998-99", "s1", "Head"),
        ("1998-99", "s2", "Other relative"),
        ("1998-99", "s3", "Other relative"),
        ("1998-99", "s4", "Other relative"),
        # GLSS5 (2005-06): title-cased .dta labels
        ("2005-06", "s1", "Head"),
        ("2005-06", "s2", "Parent/Parentlaw"),
        ("2005-06", "s3", "Son/Daughterlaw"),
        ("2005-06", "s4", "Other Relative"),
        ("2005-06", "s5", "Adopted Child"),
        # GLSS6 (2012-13)
        ("2012-13", "s1", "Head"),
        ("2012-13", "s2", "Other Relative"),
        # GLSS7 (2016-17)
        ("2016-17", "s1", "Head"),
        ("2016-17", "s2", "Parent/Parent-In-Law"),
        ("2016-17", "s3", "Other Relative"),
        ("2016-17", "s4", "Adopted / Foster/ Step Child"),
    ]
    idx = pd.MultiIndex.from_tuples(
        [(w, f"syn-{w}-{k}", "1") for w, k, _ in records],
        names=["t", "i", "pid"],
    )
    df = pd.DataFrame({"Relationship": [r for _, _, r in records]}, index=idx)
    df.attrs["id_converted"] = True
    return df


# ---------------------------------------------------------------------------
# 1. Offline synthetic unit tests (GH #797 finalize order & #1101 options)
# ---------------------------------------------------------------------------


def test_existing_kinship_key_covers_head_or_spouse_with_zero_kinship_edits():
    kin = _load_kinship_map()
    assert kin["Other Relative"] == (None, None, "consanguineal")
    assert kin[CANDIDATE_LABEL_EXISTING_KEY.title()] == (None, None, None)
    # The parenthesized variant is not yet in kinship.yml (would need 1 key).
    assert CANDIDATE_LABEL_PAREN.title() not in kin


def test_scalar_labels_comparable_routes_to_j_not_relationship():
    j_lab, map_lab = _split_labels_arg("Comparable")
    assert j_lab == "Comparable"
    assert map_lab is None

    j_lab2, map_lab2 = _split_labels_arg({"Relationship": "Comparable"})
    assert j_lab2 == "Preferred"
    assert map_lab2 == {"Relationship": "Comparable"}


def test_real_finalize_order_797_proves_option_a_comparable_snapback():
    """Real ``Country._finalize_result`` proof of the GH #1101 Comparable trap:
    when GLSS3/4 code 6 is decoded to ``Other relative of head or spouse``
    (``[null, null, null]``) and ``Comparable Label`` maps it back to
    ``Other relative``, ``_apply_categorical_mappings`` runs BEFORE
    ``_expand_kinship``, so ``labels={'Relationship': 'Comparable'}`` snaps
    ``Affinity`` back from ``<NA>`` to ``'consanguineal'``!
    """
    tbl = pd.concat(
        [
            _ghana_like_relationship_table(),
            pd.DataFrame(
                {
                    "Original Label": [CANDIDATE_LABEL_EXISTING_KEY],
                    "Preferred Label": [CANDIDATE_LABEL_EXISTING_KEY],
                    "Comparable Label": ["Other relative"],
                }
            ),
        ],
        ignore_index=True,
    )
    fake = _fake_country({"relationship": tbl})
    idx = pd.MultiIndex.from_tuples(
        [("1991-92", "syn-h1", "1"), ("1998-99", "syn-h2", "2")],
        names=["t", "i", "pid"],
    )
    raw = pd.DataFrame(
        {"Sex": ["M", "F"], "Age": [20, 25], "Relationship": [CANDIDATE_LABEL_EXISTING_KEY] * 2},
        index=idx,
    )
    raw.attrs["id_converted"] = True

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        pref = fake._finalize_result(raw.copy(), {}, "household_roster")
        comp = fake._finalize_result(
            raw.copy(), {}, "household_roster", labels={"Relationship": "Comparable"}
        )

    # Preferred keeps [NA, NA, NA]
    assert list(pref["Relationship"]) == [CANDIDATE_LABEL_EXISTING_KEY] * 2
    assert pref["Generation"].isna().all()
    assert pref["Distance"].isna().all()
    assert pref["Affinity"].isna().all()

    # Comparable maps to 'Other relative' FIRST, then _expand_kinship re-expands to consanguineal!
    assert list(comp["Relationship"]) == ["Other relative", "Other relative"]
    assert comp["Generation"].isna().all()
    assert comp["Distance"].isna().all()
    assert list(comp["Affinity"]) == ["consanguineal", "consanguineal"]


def test_real_finalize_order_797_proves_option_b_honest_comparable():
    """When ``Comparable Label`` uses ``Other relative of head or spouse``,
    both GLSS3/4 code 6 AND folded in-laws keep honest ``Affinity = <NA>``."""
    tbl = _ghana_like_relationship_table()
    tbl.loc[tbl["Comparable Label"] == "Other relative", "Comparable Label"] = (
        CANDIDATE_LABEL_EXISTING_KEY
    )
    tbl = pd.concat(
        [
            tbl,
            pd.DataFrame(
                {
                    "Original Label": ["Other relative", CANDIDATE_LABEL_EXISTING_KEY],
                    "Preferred Label": ["Other relative", CANDIDATE_LABEL_EXISTING_KEY],
                    "Comparable Label": [
                        CANDIDATE_LABEL_EXISTING_KEY,
                        CANDIDATE_LABEL_EXISTING_KEY,
                    ],
                }
            ),
        ],
        ignore_index=True,
    )
    fake = _fake_country({"relationship": tbl})
    idx = pd.MultiIndex.from_tuples(
        [
            ("1987-88", "syn-1", "1"),
            ("1991-92", "syn-2", "1"),
            ("2005-06", "syn-3", "1"),
            ("2016-17", "syn-4", "1"),
        ],
        names=["t", "i", "pid"],
    )
    raw = pd.DataFrame(
        {
            "Sex": ["M", "F", "M", "F"],
            "Age": [20, 25, 30, 35],
            "Relationship": [
                "Brother/sister in-law",
                CANDIDATE_LABEL_EXISTING_KEY,
                "Son/Daughterlaw",
                "Other Relative",
            ],
        },
        index=idx,
    )
    raw.attrs["id_converted"] = True

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        comp = fake._finalize_result(
            raw.copy(), {}, "household_roster", labels={"Relationship": "Comparable"}
        )

    assert list(comp["Relationship"]) == [CANDIDATE_LABEL_EXISTING_KEY] * 4
    assert comp["Generation"].isna().all()
    assert comp["Distance"].isna().all()
    assert comp["Affinity"].isna().all()


def test_simulate_policy_scenarios_all_five_options_offline():
    raw = _synthetic_seven_wave_raw_roster()
    tbl = _ghana_like_relationship_table()
    scenarios = simulate_policy_scenarios(raw, tbl)

    # Baseline: only the 2 Adopted rows (GLSS5 + GLSS7) have Affinity = <NA> in Preferred;
    # 0 rows have Affinity = <NA> in Comparable (Adopted folds into Child -> consanguineal).
    assert scenarios["baseline"]["preferred_total_aff_na"] == 2
    assert scenarios["baseline"]["comparable_total_aff_na"] == 0

    # Option A: 5 GLSS3/4 code 6 rows (2 in 1991-92 + 3 in 1998-99) gain Affinity=<NA> in Preferred,
    # then snap back to 0 Affinity=<NA> in Comparable!
    assert scenarios["option_a_glss34_preferred_only"]["preferred_total_aff_na"] == 2 + 5
    assert scenarios["option_a_glss34_preferred_only"]["comparable_total_aff_na"] == 0
    reclass_a = scenarios["option_a_glss34_preferred_only"]["comparable_affinity_reclassifications"]
    glss34_snap = reclass_a.loc[reclass_a["t"].isin(["1991-92", "1998-99"])]
    assert int(glss34_snap["n"].sum()) == 5
    assert set(glss34_snap["preferred_affinity"]) == {"<NA>"}
    assert set(glss34_snap["comparable_affinity"]) == {"consanguineal"}

    # Option B: Preferred still 2 + 5 = 7; Comparable coarse relative bucket has 13 rows total
    # (1987-88: Sibling + Brother/sister in-law + Other relative = 3; 1988-89: 1;
    #  1991-92: 2; 1998-99: 3; 2005-06: Son/Daughterlaw + Other Relative = 2;
    #  2012-13: 1; 2016-17: 1 -> 13).
    assert scenarios["option_b_glss34_preferred_and_honest_comparable"]["preferred_total_aff_na"] == 7
    assert scenarios["option_b_glss34_preferred_and_honest_comparable"]["comparable_total_aff_na"] == 13

    # Option C: adds 2 GLSS1/2 code-11 rows (1 in 1987-88 + 1 in 1988-89) -> 9 in Preferred, 13 in Comparable.
    assert scenarios["option_c_glss1234_preferred_and_honest_comparable"]["preferred_total_aff_na"] == 9
    assert scenarios["option_c_glss1234_preferred_and_honest_comparable"]["comparable_total_aff_na"] == 13

    # Option D: adds 3 GLSS5-7 code-7 rows -> 12 in Preferred, 13 in Comparable.
    assert scenarios["option_d_all_waves_other_relative_null_affinity"]["preferred_total_aff_na"] == 12
    assert scenarios["option_d_all_waves_other_relative_null_affinity"]["comparable_total_aff_na"] == 13


def test_simulate_policy_scenarios_supports_parenthesized_candidate_via_extra_kinship():
    raw = _synthetic_seven_wave_raw_roster()
    tbl = _ghana_like_relationship_table()
    extra = {CANDIDATE_LABEL_PAREN.title(): (None, None, None)}
    scenarios = simulate_policy_scenarios(
        raw, tbl, candidate_label=CANDIDATE_LABEL_PAREN, extra_kinship=extra
    )
    assert scenarios["option_a_glss34_preferred_only"]["preferred_total_aff_na"] == 7
    assert scenarios["option_a_glss34_preferred_only"]["comparable_total_aff_na"] == 0
    assert scenarios["option_b_glss34_preferred_and_honest_comparable"]["comparable_total_aff_na"] == 13


def test_build_relationship_replace_dict_honors_declared_categorical_key_attr():
    """Verify ``build_relationship_replace_dict`` delegates to ``_categorical_key_column``
    and respects explicit ``#+key:`` metadata even when another column precedes it."""
    tbl = pd.DataFrame(
        {
            "Notes": ["glss3/4", "glss5"],
            "Comparable Label": ["Other relative", "Parent"],
            "Original Label": ["Relative of head", "Parent/Parentlaw"],
            "Preferred Label": ["Other relative of head or spouse", "Parent"],
        }
    )
    tbl.attrs[CATEGORICAL_KEY_ATTR] = "Original Label"
    assert build_relationship_replace_dict(tbl, variant="Preferred") == {
        "Relative of head": "Other relative of head or spouse",
        "Parent/Parentlaw": "Parent",
    }
    assert build_relationship_replace_dict(tbl, variant="Comparable") == {
        "Relative of head": "Other relative",
        "Parent/Parentlaw": "Parent",
    }


def test_questionnaire_evidence_constants_cover_all_seven_waves():
    assert set(WAVE_QUESTIONNAIRE_CODE_LISTS) == set(GHANALSS_WAVES)
    assert WAVE_QUESTIONNAIRE_CODE_LISTS["1987-88"][11] == "OTHER RELATIVE OF HEAD OR OF HIS/HER SPOUSE"
    assert WAVE_QUESTIONNAIRE_CODE_LISTS["1988-89"][11] == "OTHER RELATIVE OF HEAD OR OF HIS/HER SPOUSE"
    assert WAVE_QUESTIONNAIRE_CODE_LISTS["1991-92"][6] == "Relative of head or head's spouse"
    assert WAVE_QUESTIONNAIRE_CODE_LISTS["1998-99"][6] == "Relative of head or head's spouse"
    assert WAVE_QUESTIONNAIRE_CODE_LISTS["2005-06"][7] == "Other relative"
    assert WAVE_QUESTIONNAIRE_CODE_LISTS["2012-13"][7] == "Other relative"
    assert WAVE_QUESTIONNAIRE_CODE_LISTS["2016-17"][7] == "Other relative"
    assert "brother-in-law of the head" in GLSS67_MANUAL_INLAW_EXCERPT


# ---------------------------------------------------------------------------
# 2. Offline zero-coupling, AST hygiene, and deterministic 64-hex cache proof
# ---------------------------------------------------------------------------


def test_audit_module_is_unimported_by_runtime_and_ghanalss_scripts():
    """AST proof that no runtime module or GhanaLSS script imports the audit module."""
    targets = [
        _PKG_ROOT / "__init__.py",
        _PKG_ROOT / "country.py",
        _PKG_ROOT / "transformations.py",
        _PKG_ROOT / "local_tools.py",
        *_PKG_ROOT.joinpath("countries", "GhanaLSS").rglob("*.py"),
    ]
    assert len(targets) >= 10
    for path in targets:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert "_ghanalss_glss34_code6_kinship_audit" not in alias.name, path
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert "_ghanalss_glss34_code6_kinship_audit" not in mod, path
                for alias in node.names:
                    assert alias.name != "_ghanalss_glss34_code6_kinship_audit", path


def test_audit_module_uses_sanctioned_io_only():
    """AST proof: no pyreadstat, pd.read_stata, or pd.read_parquet in audit module."""
    audit_path = _PKG_ROOT / "_ghanalss_glss34_code6_kinship_audit.py"
    source = audit_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(audit_path))

    imported_names: set[str] = set()
    attr_names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_names.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.module:
                imported_names.add(node.module)
            imported_names.update(a.name for a in node.names)
        elif isinstance(node, ast.Attribute):
            attr_names.add(node.attr)

    assert "pyreadstat" not in imported_names
    assert "read_stata" not in attr_names
    assert "read_parquet" not in attr_names
    assert "_categorical_key_column" in imported_names


def test_build_transforms_closures_do_not_reference_audit_module():
    """Verify every registered ``@build_transform`` closure is non-empty and
    never reaches ``_ghanalss_glss34_code6_kinship_audit`` (0 cache hashes moved).
    """
    assert len(_build_registry._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        assert not any(
            "_ghanalss_glss34_code6_kinship_audit" in str(part) for part in parts
        ), f"{name} unexpectedly references audit module"


def test_ghanalss_household_roster_cache_hash_is_deterministic_hex64():
    """Deterministic 64-hex cache-hash check without hardcoding a hex digest."""
    gh = lsms_library.Country("GhanaLSS")
    h1 = gh._table_cache_hash("household_roster", gh.waves)
    h2 = gh._table_cache_hash("household_roster", gh.waves)
    assert isinstance(h1, str) and _HEX64_RE.match(h1)
    assert h1 == h2


# ---------------------------------------------------------------------------
# 3. Held-data 7-wave integration assertions (requires_s3 / local L1 blobs)
# ---------------------------------------------------------------------------


@pytest.mark.requires_s3
def test_held_ghanalss_seven_wave_counts_labels_and_comparable_simulation():
    report = audit_ghanalss_glss34_code6_kinship()

    # Exact total roster rows across 7 waves
    assert report["served_row_count"] == 246594

    # Exact GH #1101 code 6 counts in GLSS3 and GLSS4
    assert report["glss34_code6_counts"] == EXPECTED_GLSS34_CODE6_COUNTS
    assert report["glss34_code6_total"] == 2977

    # Exact GLSS1/2 code 11 ("OTHER RELATIVE OF HEAD OR OF HIS/HER SPOUSE")
    assert report["glss12_code11_counts"] == {"1987-88": 560, "1988-89": 685}
    assert report["glss12_code11_total"] == 1245

    # Exact GLSS5/6/7 code 7 ("Other relative") and code 5 ("Parent/Parent-in-law")
    assert report["glss567_code7_counts"] == {
        "2005-06": 2209,
        "2012-13": 3896,
        "2016-17": 3531,
    }
    assert report["glss567_code7_total"] == 9636
    assert report["glss567_code5_counts"] == {
        "2005-06": 466,
        "2012-13": 897,
        "2016-17": 1094,
    }
    assert report["glss567_code5_total"] == 2457

    # Verify embedded Stata value-label presence across waves
    raw = report["raw_wave_codes"]
    by_wave_has_labels = raw.groupby("t")["has_embedded_stata_labels"].first().to_dict()
    assert by_wave_has_labels == {
        "1987-88": False,
        "1988-89": False,
        "1991-92": False,
        "1998-99": False,
        "2005-06": True,
        "2012-13": True,
        "2016-17": True,
    }

    # Verify per-wave totals
    wave_totals = raw.groupby("t")["n"].sum().to_dict()
    assert wave_totals == {
        "1987-88": 15492,
        "1988-89": 14924,
        "1991-92": 20403,
        "1998-99": 26411,
        "2005-06": 37128,
        "2012-13": 72372,
        "2016-17": 59864,
    }

    # Verify scalar labels='Comparable' silently equals Preferred (targets j only)
    assert report["scalar_labels_comparable_equals_preferred"] is True

    # Verify reconstructed pre-finalize simulation matches real served outputs exactly
    assert report["baseline_simulation_parity_preferred"] is True
    assert report["baseline_simulation_parity_comparable"] is True

    # Pin counterfactual scenario Affinity=<NA> totals across all 246,594 rows
    sc = report["scenarios"]
    assert sc["baseline"]["preferred_total_aff_na"] == 1464
    assert sc["baseline"]["comparable_total_aff_na"] == 0

    # Option A: GLSS3/4 Preferred -> +2,977 Affinity=<NA>, Comparable snaps back to 0!
    assert sc["option_a_glss34_preferred_only"]["preferred_total_aff_na"] == 1464 + 2977
    assert sc["option_a_glss34_preferred_only"]["comparable_total_aff_na"] == 0

    # Option B: GLSS3/4 Preferred -> 4,441; honest Comparable -> 16,060
    assert sc["option_b_glss34_preferred_and_honest_comparable"]["preferred_total_aff_na"] == 4441
    assert sc["option_b_glss34_preferred_and_honest_comparable"]["comparable_total_aff_na"] == 16060

    # Option C: GLSS1-4 printed head-or-spouse -> 1,464 + 4,222 = 5,686; honest Comparable -> 16,060
    assert sc["option_c_glss1234_preferred_and_honest_comparable"]["preferred_total_aff_na"] == 5686
    assert sc["option_c_glss1234_preferred_and_honest_comparable"]["comparable_total_aff_na"] == 16060

    # Option D: All 7 waves' Other relative -> 1,464 + 13,858 = 15,322; honest Comparable -> 16,060
    assert sc["option_d_all_waves_other_relative_null_affinity"]["preferred_total_aff_na"] == 15322
    assert sc["option_d_all_waves_other_relative_null_affinity"]["comparable_total_aff_na"] == 16060

    # Cache-hash cost audit: 22/22 GhanaLSS tables carry 1991-92/1998-99 wave hashes
    cost = report["cache_hash_cost"]
    assert cost["n_tables"] == 22
    assert cost["n_tables_with_glss34_wave_hash"] == 22
    assert cost["deterministic"] is True
    assert cost["all_hex64"] is True
