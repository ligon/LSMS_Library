"""GH #1080 & #1079: full-corpus categorical cascade census, cache-hash closure
probe, policy prototypes, and zero-hash-coupling proof.

100% source-free: inspects packaged Org mapping tables, YAML ``mapping:`` /
``mappings:`` declarations, Python AST call sites, ``Country``/``Wave``
read-time categorical resolvers, and ``_build_registry`` closures without
reading any DVC microdata blob.
"""
from __future__ import annotations

import ast
import inspect
import re
import subprocess
import sys
import warnings
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry as br
from lsms_library import country as cmod
from lsms_library import local_tools as lt
from lsms_library._categorical_cascade_corpus_audit import (
    CategoricalMappingWarning,
    ISA_COUNTRIES,
    MissingCategoricalColumnError,
    audit_cascade_call_sites,
    audit_cascade_org_corpus,
    audit_multi_level_shadows,
    audit_yaml_mappings,
    probe_categorical_cache_hash_closures,
    simulate_empty_table_policy,
    simulate_missing_column_policy,
)

PKG_ROOT = Path(ll.__file__).resolve().parent
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Part A: Full-corpus Org & read-time resolver census (GH #1080)
# ---------------------------------------------------------------------------


def test_part_a_full_corpus_cascade_org_census():
    """Pin exact full-corpus level/file/table counts (global + ISA-8 + non-ISA
    30 registered + 11 unregistered) and assert 0 empties / 0 duplicates."""
    res = audit_cascade_org_corpus()

    assert res["corpus"] == {
        "registered_countries": 38,
        "isa8_countries": 8,
        "non_isa_registered_countries": 30,
        "unregistered_country_dirs": 11,
        "total_country_dirs": 49,
        "declared_waves_exercised": 148,
    }

    buckets = res["buckets"]
    assert buckets["global"]["levels"] == 1
    assert buckets["global"]["files"] == 6
    assert buckets["global"]["declared_tables"] == 5

    assert buckets["isa8"]["levels"] == 49
    assert buckets["isa8"]["files"] == 9
    assert buckets["isa8"]["declared_tables"] == 167

    assert buckets["non_isa_registered"]["levels"] == 120
    assert buckets["non_isa_registered"]["files"] == 37
    assert buckets["non_isa_registered"]["declared_tables"] == 205

    assert buckets["unregistered"]["levels"] == 2
    assert buckets["unregistered"]["files"] == 0
    assert buckets["unregistered"]["declared_tables"] == 0

    totals = res["totals"]
    assert totals["levels"] == 172
    assert totals["files"] == 52
    assert totals["declared_tables"] == 377
    assert totals["all_dfs_tables"] == 377
    assert totals["tblnames"] == 0
    assert totals["within_file_duplicates"] == 0
    assert totals["zero_row_tables"] == 0
    assert totals["bare_name_blocks"] == 0
    assert totals["all_null_tables"] == 0
    assert totals["files_with_unnamed_tables"] == 8
    assert totals["unnamed_tables"] == 16

    assert res["zero_row_tables"] == []
    assert res["bare_name_blocks"] == []
    assert res["all_null_tables"] == []
    assert res["within_file_duplicates"] == []
    assert res["tblnames"] == []

    # Unnamed tables are strictly the 8 known documentation/inline-prose files
    unnamed_files = {entry["file"]: entry["count"] for entry in res["unnamed_tables"]}
    assert unnamed_files == {
        "categorical_mapping/canonical_education_labels.org": 1,
        "categorical_mapping/canonical_housing_labels.org": 5,
        "countries/Ethiopia/_/categorical_mapping.org": 1,
        "countries/Azerbaijan/_/categorical_mapping.org": 1,
        "countries/GhanaLSS/_/categorical_mapping.org": 2,
        "countries/GhanaSPS/_/categorical_mapping.org": 4,
        "countries/Kosovo/_/categorical_mapping.org": 1,
        "countries/Peru/_/categorical_mapping.org": 1,
    }

    # Read-time Country.categorical_mapping and Wave.categorical_mapping clean across all 38 countries / 148 waves
    rex = res["resolver_exercise"]
    assert rex["countries_checked"] == 38
    assert rex["waves_checked"] == 148
    assert rex["country_errors"] == []
    assert rex["wave_errors"] == []
    assert rex["country_warnings"] == []
    assert rex["wave_warnings"] == []
    assert rex["country_empty_tables"] == []
    assert rex["wave_empty_tables"] == []

    # Non-cascade .org files (unit_labels.org, units.org, food_items.org, etc.) have 0 duplicates
    non_cascade = res["non_cascade_org_files"]
    assert len(non_cascade) == 21
    assert all(entry["duplicates"] == 0 for entry in non_cascade)
    non_table_only_files = {
        entry["file"] for entry in non_cascade if entry["non_table_or_empty_names"]
    }
    assert non_table_only_files == {
        "Nigeria/_/demands.org",
        "Tanzania/_/demands.org",
        "Uganda/_/nutrition.org",
    }


# ---------------------------------------------------------------------------
# Part B: Full-corpus Python AST + YAML + Multi-level shadow census (GH #1079)
# ---------------------------------------------------------------------------


def test_part_b_full_corpus_ast_call_sites_and_zero_fallthrough():
    """Pin AST call-site census and verify 0 live #1079 value/key column fallthroughs."""
    res = audit_cascade_call_sites()

    assert res["python_files_scanned"] == 1069
    assert res["total_target_call_sites"] == 261
    assert res["by_func"] == {
        "_get_packaged_categorical_mapping": 10,
        "all_dfs_from_orgfile": 13,
        "code_label_map": 18,
        "df_data_grabber": 2,
        "df_from_orgfile": 82,
        "get_categorical_mapping": 132,
        "load_categorical_level": 4,
    }

    cs = res["cascade_call_sites"]
    assert cs["total"] == 160
    assert cs["dta_calls"] == 12
    assert cs["org_calls"] == 148
    assert cs["static_org_calls"] == 109
    assert cs["dynamic_wrapper_org_calls"] == 39
    assert cs["country_static_checked"] == 105
    assert cs["country_static_replayed"] == 103
    assert cs["wrapper_expanded_requests"] == 107
    assert cs["wrapper_expanded_replayed"] == 104

    assert res["live_value_fallthroughs"] == []
    assert res["live_key_fallthroughs"] == []
    assert res["missing_column_sites"] == []
    assert res["absent_everywhere_sites"] == []


def test_part_b_full_corpus_yaml_mappings_clean():
    """Pin sanctioned load_yaml scan of all data_info.yml / data_scheme.yml."""
    res = audit_yaml_mappings()

    assert res["yaml_parse_errors"] == []
    assert res["total_mapping_entries"] == 1050
    assert res["categorical_table_refs"] == 192
    assert res["isa8_refs"] == 55
    assert res["non_isa_refs"] == 137
    assert len(res["by_table"]) == 25
    assert res["issues"] == []


def test_part_b_multi_level_shadows_and_latent_column_gaps():
    """Pin all 71 multi-level table shadows and the exact 13 latent #1079
    column-gap surfaces (9 wave->country in GhanaLSS, 4 country->global `u`)."""
    res = audit_multi_level_shadows()

    assert res["total_shadows"] == 71
    assert res["latent_column_gap_count"] == 13

    gap_keys = {
        (g["kind"], g["country"], g["wave_folder"], g["table"])
        for g in res["latent_column_gaps"]
    }
    expected_gaps = {
        ("wave->country", "GhanaLSS", "1987-88", "harmonize_food"),
        ("wave->country", "GhanaLSS", "1988-89", "harmonize_food"),
        ("wave->country", "GhanaLSS", "1991-92", "harmonize_food"),
        ("wave->country", "GhanaLSS", "1991-92", "relationship"),
        ("wave->country", "GhanaLSS", "1998-99", "harmonize_food"),
        ("wave->country", "GhanaLSS", "1998-99", "relationship"),
        ("wave->country", "GhanaLSS", "2005-06", "harmonize_food"),
        ("wave->country", "GhanaLSS", "2012-13", "harmonize_food"),
        ("wave->country", "GhanaLSS", "2016-17", "harmonize_food"),
        ("country->global", "Malawi", None, "u"),
        ("country->global", "Mali", None, "u"),
        ("country->global", "Nigeria", None, "u"),
        ("country->global", "Uganda", None, "u"),
    }
    assert gap_keys == expected_gaps


# ---------------------------------------------------------------------------
# Part C: Cache-hash closure probe & empirical sensitivity proof
# ---------------------------------------------------------------------------


def test_part_c_cache_hash_closure_probe_counts():
    """Pin exact _BUILD_TRANSFORMS and framework_imports_fingerprint sensitivity
    counts for local_tools.py vs country.py categorical callables."""
    res = probe_categorical_cache_hash_closures()

    assert res["registered_countries"] == 38
    assert res["total_country_tables"] == 640
    assert res["total_wave_tables"] == 2767

    calls = res["callables"]
    # #1080 read-time loaders/mergers are ALL inside ALL-scoped _BUILD_TRANSFORMS -> 640/640
    for qname in (
        "lsms_library.local_tools.load_categorical_level",
        "lsms_library.local_tools.all_dfs_from_orgfile",
        "lsms_library.local_tools._all_dfs_from_org_lines",
        "lsms_library.local_tools.df_from_orgfile",
        "lsms_library.country.Country.categorical_mapping",
        "lsms_library.country.Wave.categorical_mapping",
        "lsms_library.country._merge_categorical_tables",
        "lsms_library.country._row_union_categorical",
        "lsms_library.country._categorical_key_column",
    ):
        entry = calls[qname]
        assert entry["in_build_transforms"] is True, qname
        assert entry["country_tables_moved"] == 640, qname
        assert entry["wave_tables_moved"] == 2767, qname

    # #1079 cascade callables are NOT in _BUILD_TRANSFORMS, but DO move via framework_imports_fingerprint
    gcm = calls["lsms_library.local_tools.get_categorical_mapping"]
    assert gcm["in_build_transforms"] is False
    assert gcm["country_tables_moved"] == 382
    assert gcm["country_tables_fw_only"] == 382
    assert gcm["wave_tables_moved"] == 1797
    assert len(gcm["countries_fw_only"]) == 13

    clm = calls["lsms_library.local_tools.code_label_map"]
    assert clm["in_build_transforms"] is False
    assert clm["country_tables_moved"] == 166
    assert clm["wave_tables_moved"] == 789
    assert len(clm["countries_fw_only"]) == 6

    shared_guard = calls["lsms_library.local_tools._raise_if_declared_empty"]
    assert shared_guard["in_build_transforms"] is False
    assert shared_guard["country_tables_moved"] == 392
    assert shared_guard["wave_tables_moved"] == 1873
    assert len(shared_guard["countries_fw_only"]) == 14

    # Even Country._apply_categorical_mappings moves 278/640 via FW imports
    acm = calls["lsms_library.country.Country._apply_categorical_mappings"]
    assert acm["in_build_transforms"] is False
    assert acm["country_tables_moved"] == 278
    assert acm["wave_tables_moved"] == 672

    # Only pure post-read helpers have 0 hash movement
    for qname in (
        "lsms_library.country.Country._unit_kg_factors",
        "lsms_library.country.Country._market_lookup",
    ):
        assert calls[qname]["in_build_transforms"] is False
        assert calls[qname]["country_tables_moved"] == 0
        assert calls[qname]["wave_tables_moved"] == 0


def test_part_c_empirical_hash_movement_via_monkeypatch(monkeypatch):
    """Verify via simulated source edits that load_categorical_level moves every
    country while get_categorical_mapping moves Uganda (not Albania/Peru) and
    code_label_map moves Peru (not Albania/Uganda)."""
    orig_getsource = inspect.getsource

    def _moved(target_fn, country_name: str) -> bool:
        c = ll.Country(country_name, preload_panel_ids=False)
        tbl = c.data_scheme[0]
        br.clear_caches()
        h_before = c._table_cache_hash(tbl, c.waves)
        assert isinstance(h_before, str) and HEX64_RE.match(h_before)

        def _patched(obj):
            src = orig_getsource(obj)
            if obj is target_fn:
                return src + "\n    _probe_marker = 1\n"
            return src

        monkeypatch.setattr(inspect, "getsource", _patched)
        br.clear_caches()
        try:
            h_after = c._table_cache_hash(tbl, c.waves)
            assert isinstance(h_after, str) and HEX64_RE.match(h_after)
            return h_before != h_after
        finally:
            monkeypatch.setattr(inspect, "getsource", orig_getsource)
            br.clear_caches()

    # #1080 read-time loader moves ALL countries
    assert _moved(lt.load_categorical_level, "Albania") is True
    assert _moved(lt.load_categorical_level, "Peru") is True
    assert _moved(lt.load_categorical_level, "Uganda") is True
    assert _moved(cmod._merge_categorical_tables, "Albania") is True

    # #1079 cascade functions move only countries whose build scripts import them
    assert _moved(lt.get_categorical_mapping, "Albania") is False
    assert _moved(lt.get_categorical_mapping, "Peru") is False
    assert _moved(lt.get_categorical_mapping, "Uganda") is True

    assert _moved(lt.code_label_map, "Albania") is False
    assert _moved(lt.code_label_map, "Peru") is True
    assert _moved(lt.code_label_map, "Uganda") is False


# ---------------------------------------------------------------------------
# Part C: Synthetic Option A refusal vs Option B warning prototypes
# ---------------------------------------------------------------------------

EMPTY_READTIME_SHAPES = {
    "header_only": (
        "#+name: foo\n| Original Label | Preferred Label |\n|---+---|\n\n"
        "#+name: other\n| Code | Label |\n|---+---|\n| 1 | ok |\n"
    ),
    "header_rule_at_eof": (
        "#+name: foo\n| Original Label | Preferred Label |\n|---+---|\n"
    ),
    "header_at_eof": "#+name: foo\n| Original Label | Preferred Label |\n",
    "bare_name": "#+name: foo\n\nsome prose\n",
    "all_null_separator": (
        "#+name: foo\n| Original Label | Preferred Label |\n"
        "|---+---|\n| --- | --- |\n"
    ),
}


@pytest.mark.parametrize("shape", sorted(EMPTY_READTIME_SHAPES))
def test_gh1080_option_a_vs_option_b_prototypes_non_additive(tmp_path, shape):
    """Compare baseline silent wipe vs Option A refusal vs Option B warning
    across all 5 #1080 empty/all-null shapes for a non-additive table."""
    level = tmp_path / "_"
    level.mkdir()
    (level / "categorical_mapping.org").write_text(
        EMPTY_READTIME_SHAPES[shape], encoding="utf-8"
    )
    global_maps = {
        "foo": pd.DataFrame({"Original Label": ["kg"], "Preferred Label": ["Kg"]})
    }

    # Baseline silently replaces the global table with an empty / all-null frame
    base = simulate_empty_table_policy(level, global_maps=global_maps, policy="baseline")
    assert base["foo"].dropna(how="all").empty

    # Option A refuses with EmptyCategoricalTableError (RuntimeError)
    with pytest.raises(lt.EmptyCategoricalTableError, match="foo"):
        simulate_empty_table_policy(level, global_maps=global_maps, policy="option_a")

    # Option B warns and preserves the global table
    with pytest.warns(CategoricalMappingWarning, match="foo"):
        opt_b = simulate_empty_table_policy(level, global_maps=global_maps, policy="option_b")
    assert list(opt_b["foo"]["Preferred Label"]) == ["Kg"]


def test_gh1080_additive_bare_name_silent_wipe_prevented(tmp_path):
    """For additive table `u`, a bare `#+name: u` with no columns wipes global
    rows under baseline merge; Option A raises and Option B warns + preserves."""
    level = tmp_path / "_"
    level.mkdir()
    (level / "categorical_mapping.org").write_text("#+name: u\n", encoding="utf-8")
    global_u = pd.DataFrame({"Original Label": ["kg"], "Preferred Label": ["Kg"]})

    base = simulate_empty_table_policy(level, global_maps={"u": global_u}, policy="baseline")
    assert base["u"].empty

    with pytest.raises(lt.EmptyCategoricalTableError, match="'u'"):
        simulate_empty_table_policy(level, global_maps={"u": global_u}, policy="option_a")

    with pytest.warns(CategoricalMappingWarning, match="'u'"):
        opt_b = simulate_empty_table_policy(level, global_maps={"u": global_u}, policy="option_b")
    assert list(opt_b["u"]["Original Label"]) == ["kg"]


@pytest.mark.parametrize(
    "local_org,missing_desc",
    [
        (
            "#+name: foo\n| Code | Other |\n|---+---|\n| 1 | x |\n| 2 | y |\n",
            "Label",
        ),
        (
            "#+name: foo\n| Original Label | Label |\n|---+---|\n| a | x |\n| b | y |\n",
            "Code",
        ),
    ],
)
def test_gh1079_option_a_vs_option_b_prototypes_missing_column(tmp_path, local_org, missing_desc):
    """Compare baseline silent fallthrough vs Option A MissingCategoricalColumnError
    vs Option B CategoricalMappingWarning when a non-empty local table lacks the
    requested value or key column."""
    wave = tmp_path / "wave" / "_"
    country = tmp_path / "country" / "_"
    wave.mkdir(parents=True)
    country.mkdir(parents=True)
    (wave / "categorical_mapping.org").write_text(local_org, encoding="utf-8")
    (country / "categorical_mapping.org").write_text(
        "#+name: foo\n| Code | Label |\n|---+---|\n| 1 | lower |\n| 2 | lower2 |\n",
        encoding="utf-8",
    )
    dirs = [str(wave) + "/", str(country) + "/"]

    # Baseline silently falls through to country level
    assert simulate_missing_column_policy(
        tablename="foo", dirs=dirs, idxvars="Code", value_col="Label", policy="baseline"
    ) == {"1": "lower", "2": "lower2"}

    # Option A raises MissingCategoricalColumnError (RuntimeError, escapes KeyError/ValueError)
    assert issubclass(MissingCategoricalColumnError, RuntimeError)
    for base_cls in (KeyError, ValueError, LookupError):
        assert not issubclass(MissingCategoricalColumnError, base_cls)
    with pytest.raises(MissingCategoricalColumnError) as exc_info:
        try:
            simulate_missing_column_policy(
                tablename="foo", dirs=dirs, idxvars="Code", value_col="Label", policy="option_a"
            )
        except (FileNotFoundError, KeyError, ValueError):
            pytest.fail("MissingCategoricalColumnError was caught as 'absent'")
    assert missing_desc in str(exc_info.value)
    assert str(country / "categorical_mapping.org") in str(exc_info.value)

    # Option B warns loudly and falls through with disclosure
    with pytest.warns(CategoricalMappingWarning, match=missing_desc):
        res = simulate_missing_column_policy(
            tablename="foo", dirs=dirs, idxvars="Code", value_col="Label", policy="option_b"
        )
    assert res == {"1": "lower", "2": "lower2"}


# ---------------------------------------------------------------------------
# Zero-hash-coupling proof (AST + _BUILD_TRANSFORMS closure + subprocess)
# ---------------------------------------------------------------------------


def test_audit_module_has_zero_runtime_or_build_closure_coupling():
    """Prove `_categorical_cascade_corpus_audit` is unimported at runtime, absent
    from every `_BUILD_TRANSFORMS` closure, and absent from every non-test import."""
    # 1. Static AST check: no file under lsms_library/ imports this audit module
    for py_path in sorted(PKG_ROOT.rglob("*.py")):
        if py_path.name == "_categorical_cascade_corpus_audit.py":
            continue
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert "_categorical_cascade_corpus_audit" not in alias.name, py_path
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert "_categorical_cascade_corpus_audit" not in mod, py_path
                for alias in node.names:
                    assert "_categorical_cascade_corpus_audit" not in alias.name, py_path

    # 2. _BUILD_TRANSFORMS closure check (exact required tuple unpacking)
    assert len(br._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in br._BUILD_TRANSFORMS.items():
        parts = br._closure_parts(fn, set())
        assert len(parts) > 0, name
        assert not any("_categorical_cascade_corpus_audit" in p for p in parts), name

    # 3. Fresh subprocess check: importing lsms_library & hashing produces deterministic 64-hex without loading audit module
    code = (
        "import re, sys\n"
        "import lsms_library as ll\n"
        "from lsms_library import Country\n"
        "from lsms_library._build_registry import build_transforms_fingerprint\n"
        "mod = 'lsms_library._categorical_cascade_corpus_audit'\n"
        "assert mod not in sys.modules\n"
        "fp1 = build_transforms_fingerprint()\n"
        "fp2 = build_transforms_fingerprint()\n"
        "assert fp1 == fp2 and re.fullmatch(r'[0-9a-f]{64}', fp1)\n"
        "for cn in ('Uganda', 'GhanaLSS', 'Albania'):\n"
        "    c = Country(cn, preload_panel_ids=False)\n"
        "    tbl = c.data_scheme[0]\n"
        "    h1 = c._table_cache_hash(tbl, c.waves)\n"
        "    h2 = c._table_cache_hash(tbl, c.waves)\n"
        "    assert h1 == h2 and re.fullmatch(r'[0-9a-f]{64}', h1)\n"
        "assert mod not in sys.modules\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
