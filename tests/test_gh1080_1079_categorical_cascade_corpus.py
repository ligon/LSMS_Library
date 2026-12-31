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
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry as br
from lsms_library import _categorical_cascade_corpus_audit as audit
from lsms_library import catalog
from lsms_library import country as cmod
from lsms_library.paths import countries_root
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


COUNTRIES = countries_root().resolve()


@pytest.fixture(scope="module")
def catalogue():
    return {name: ll.Country(name, preload_panel_ids=False) for name in ll.countries()}


def _declared_tables(level):
    """Raw names, counted independently of the audit and the Org parser."""
    return [
        name.strip()
        for path in lt.categorical_mapping_files(level)
        for name in re.findall(r"^\s*#\+name:(.*)$", path.read_text(encoding="utf-8"), re.I | re.M)
    ]


def test_part_a_full_corpus_cascade_org_census(catalogue):
    """Every physical level and declaration must be counted and parsed."""
    res = audit_cascade_org_corpus()
    dirs = {p.name for p in COUNTRIES.glob("[!.]*") if p.is_dir()}
    registered = set(catalogue)
    isa = set(ISA_COUNTRIES)
    assert len(isa) == 8
    assert isa <= registered <= dirs
    waves = sum(len(c.waves) for c in catalogue.values())

    assert res["corpus"] == {
        "registered_countries": len(registered),
        "isa8_countries": len(isa),
        "non_isa_registered_countries": len(registered - isa),
        "unregistered_country_dirs": len(dirs - registered),
        "total_country_dirs": len(dirs),
        "declared_waves_exercised": waves,
    }

    # Physical folders can outnumber visits (or serve several at once).
    levels = {"global": [PKG_ROOT], "isa8": [], "non_isa_registered": [], "unregistered": []}
    for name in dirs:
        bucket = "isa8" if name in isa else "non_isa_registered" if name in registered else "unregistered"
        root = COUNTRIES / name
        levels[bucket].extend(
            level for level in [root / "_", *root.glob("[!.]*/_")]
            if level.is_dir() and level.parent.name != "_"
        )
    assert res["buckets"].keys() == levels.keys()
    totals = res["totals"]
    expected = Counter()
    for bucket, paths in levels.items():
        names = sum(len(_declared_tables(p)) for p in paths)
        scope = {
            "levels": len(paths),
            "files": sum(len(lt.categorical_mapping_files(p)) for p in paths),
            "declared_tables": names,
            "all_dfs_tables": names,
        }
        for key, count in scope.items():
            assert res["buckets"][bucket][key] == count, (bucket, key)
        expected.update(scope)
    for key, count in expected.items():
        assert totals[key] == count, key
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

    # Exercise every registered country and logical wave.
    rex = res["resolver_exercise"]
    assert rex["countries_checked"] == len(registered)
    assert rex["waves_checked"] == waves
    assert rex["country_errors"] == []
    assert rex["wave_errors"] == []
    assert rex["country_warnings"] == []
    assert rex["wave_warnings"] == []
    assert rex["country_empty_tables"] == []
    assert rex["wave_empty_tables"] == []

    # Non-cascade .org files (unit_labels.org, units.org, food_items.org, etc.) have 0 duplicates
    non_cascade = res["non_cascade_org_files"]
    expected_paths = {
        p.relative_to(COUNTRIES).as_posix()
        for name in dirs for p in (COUNTRIES / name).rglob("*.org")
        if p.name not in {"CONTENTS.org", "LICENSE.org", "SOURCE.org", "README.org", "categorical_mapping.org"}
        and p.parent.name != "categorical_mapping" and "Documentation" not in p.parts
    }
    assert sorted(entry["file"] for entry in non_cascade) == sorted(expected_paths)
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


def _python_census():
    """Count the packaged calls independently, including in-file wrapper callers."""
    files = set(COUNTRIES.rglob("*.py"))
    files.update(p for p in PKG_ROOT.rglob("*.py") if p.relative_to(PKG_ROOT).parts[0] != "countries")
    files.remove(PKG_ROOT / "_categorical_cascade_corpus_audit.py")
    explicit_global = set()
    targets = {"get_categorical_mapping", "_get_packaged_categorical_mapping", "code_label_map"}
    others = {"df_from_orgfile", "all_dfs_from_orgfile", "load_categorical_level", "df_data_grabber"}
    calls, buckets, counts = Counter(), Counter(), Counter()
    for path in sorted(files):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        bucket = "framework"
        if path.is_relative_to(COUNTRIES):
            rel = path.relative_to(COUNTRIES)
            bucket = "isa8" if rel.parts[0] in ISA_COUNTRIES else "non_isa"
        constants = {
            name.id: stmt.value.value
            for stmt in tree.body if isinstance(stmt, ast.Assign)
            if isinstance(stmt.value, ast.Constant)
            for name in stmt.targets if isinstance(name, ast.Name)
        }

        def argument(call, position, key):
            if len(call.args) > position:
                return call.args[position]
            return next((kw.value for kw in call.keywords if kw.arg == key), None)

        def literal(node):
            if isinstance(node, ast.Name):
                return constants.get(node.id)
            return node.value if isinstance(node, ast.Constant) else None

        def caller_literal(call, expression):
            # A direct caller may pass a local constant or its own declared
            # default rather than a string literal at the call site.
            if isinstance(expression, ast.Name):
                enclosing = [
                    f for f in ast.walk(tree) if isinstance(f, ast.FunctionDef)
                    and f.lineno <= call.lineno <= f.end_lineno
                ]
                if enclosing:
                    outer = max(enclosing, key=lambda f: f.lineno)
                    for stmt in reversed(outer.body):
                        if isinstance(stmt, ast.Assign) and stmt.lineno < call.lineno:
                            if any(isinstance(t, ast.Name) and t.id == expression.id for t in stmt.targets):
                                return literal(stmt.value)
                    positional = outer.args.posonlyargs + outer.args.args
                    defaults = [None] * (len(positional) - len(outer.args.defaults)) + outer.args.defaults
                    for arg, default in zip(positional + outer.args.kwonlyargs, defaults + outer.args.kw_defaults):
                        if arg.arg == expression.id:
                            return literal(default)
            return literal(expression)

        def name(call):
            return getattr(call.func, "id", getattr(call.func, "attr", None))

        sites = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]
        for node in sites:
            fn = name(node)
            if fn not in targets and fn not in others:
                continue
            source = literal(argument(node, 0, "fn"))
            if fn == "df_data_grabber" and not (
                any(k.arg == "orgtbl" for k in node.keywords)
                or str(source).endswith(".org")
            ):
                continue
            calls[fn] += 1
            buckets[f"{bucket}:{fn}"] += 1
            if fn not in targets:
                continue
            counts["total"] += 1
            if fn != "code_label_map" and (
                (len(node.args) == 1 and not node.keywords)
                or str(source).lower().endswith(".dta")
            ):
                counts["dta_calls"] += 1
                continue
            counts["org_calls"] += 1
            levels = argument(node, 1 if fn == "code_label_map" else 3, "dirs")
            if bucket != "framework" and isinstance(levels, ast.List) and not levels.elts:
                explicit_global.add((f"countries/{rel.as_posix()}", node.lineno))
            tbl = argument(node, 0 if fn == "code_label_map" else 1, "tablename")
            if isinstance(literal(tbl), str):
                counts["static_org_calls"] += 1
                if bucket != "framework":
                    counts["country_static_checked"] += 1
                continue
            counts["dynamic_wrapper_org_calls"] += 1
            if bucket == "framework" or not isinstance(tbl, ast.Name):
                continue
            for wrapper in (f for f in ast.walk(tree) if isinstance(f, ast.FunctionDef)):
                args = [a.arg for a in wrapper.args.args]
                if tbl.id in args and node in ast.walk(wrapper):
                    idx = args.index(tbl.id)
                    counts["wrapper_expanded_requests"] += sum(
                        isinstance(caller_literal(c, argument(c, idx, tbl.id)), str)
                        for c in sites if name(c) == wrapper.name
                    )
    return len(files), calls, buckets, counts, explicit_global


def test_part_b_full_corpus_ast_call_sites_and_zero_fallthrough():
    """Cover every current call site and preserve the known replay boundaries."""
    res = audit_cascade_call_sites()
    files, calls, buckets, counts, explicit_global = _python_census()
    assert res["python_files_scanned"] == files
    assert res["total_target_call_sites"] == sum(calls.values())
    assert res["by_func"] == dict(calls)
    assert res["by_bucket_func"] == dict(buckets)

    # Check the actual selection at each explicit global-only call.
    checked = res["checked_requests"]
    assert len(checked) == counts["country_static_checked"] + counts["wrapper_expanded_requests"]
    assert res["dirs_sources"] == Counter(r["dirs_source"] for r in checked)
    assert all(r["tablename"] is None for r in res["unknown_wrapper_callers"])
    framework = res["framework_org_sites"]
    assert all(r["bucket"] == "framework" and r["check"] is None for r in framework)
    assert sum(r["tablename"] is not None for r in framework) == (
        counts["static_org_calls"] - counts["country_static_checked"]
    )
    global_calls = {
        (r["file"], r["line"]): r for r in checked
        if "line" in r and r["dirs_source"] == "literal" and r["dirs"] == []
    }
    assert global_calls.keys() == explicit_global
    assert explicit_global
    for request in global_calls.values():
        expected = lt.categorical_level_table_file(PKG_ROOT, request["tablename"])
        assert request["check"]["selected_level"] == expected.relative_to(PKG_ROOT).as_posix()

    # Keep the two unknown keys explicit. The three **columns expansions that
    # were formerly unreplayed must now each succeed with the caller's values.
    expected_static = {
        ("countries/Malawi/_/malawi.py", "harmonize_food"),
        ("countries/Tanzania/_/tanzania.py", "harmonize_species"),
    }
    bound = [
        r for r in checked if r["file"] == "countries/Burkina_Faso/2021-22/_/market_prices.py"
        and r.get("wrapper") == "table"
    ]
    assert len(bound) == 3
    assert {r["tablename"]: r["val_cols"] for r in bound} == {
        "market_price_units": ["Preferred Label", "Code"],
        "harmonize_food": ["Preferred Label"],
        "market_price_food": ["Preferred Label"],
    }
    for r in bound:
        assert r["key_cols"] == ["Original Label"]
        assert r["check"]["replayed_ok"], r

    cs = res["cascade_call_sites"]
    counts["country_static_replayed"] = counts["country_static_checked"] - len(expected_static)
    counts["wrapper_expanded_replayed"] = counts["wrapper_expanded_requests"]
    assert cs == dict(counts), res["unreplayed_requests"]
    skipped = res["unreplayed_requests"]
    assert len(skipped) == len(expected_static)
    assert {(r["file"], r["tablename"]) for r in skipped if "wrapper" not in r} == expected_static
    for r in skipped:
        assert r["check"]["status"] == "unresolved_arguments", r
        assert r["check"]["first_declaration"]
        assert r["check"]["selected_level"] is None
        assert r["check"]["replay_error"] is None, r
        assert (r["key_cols"], r["val_cols"]) == (None, ["Preferred Label"])

    assert res["live_value_fallthroughs"] == []
    assert res["live_key_fallthroughs"] == []
    assert res["inferred_fallthroughs"] == []
    assert res["missing_column_sites"] == []
    assert res["absent_everywhere_sites"] == []


def test_unknown_tables_reported_for_direct_and_wrapped_calls(tmp_path, monkeypatch):
    """A newly introduced unresolved request must be visible in either form."""
    country = tmp_path / "countries" / "Example" / "_"
    country.mkdir(parents=True)
    (country / "mapping.py").write_text(
        "def lookup(name):\n"
        "    return code_label_map(name, dirs)\n"
        "lookup('unknown_wrapped')\n"
        "code_label_map('unknown_direct', dirs)\n"
        "lookup('present')\n",
        encoding="utf-8",
    )
    (country / "categorical_mapping.org").write_text(
        "#+name: present\n| Code | Label |\n|------+-------|\n| 1 | Known |\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "_pkg_root", lambda: tmp_path)
    monkeypatch.setattr(audit, "countries_root", lambda: tmp_path / "countries")
    monkeypatch.setattr(lt, "global_categorical_level", lambda: tmp_path)
    result = audit_cascade_call_sites()
    assert result["cascade_call_sites"]["wrapper_expanded_replayed"] == 1
    assert result["missing_column_sites"] == []
    for key in ("absent_everywhere_sites", "unreplayed_requests"):
        assert sorted(r["tablename"] for r in result[key]) == ["unknown_direct", "unknown_wrapped"]


@pytest.fixture
def external_config(tmp_path, monkeypatch):
    """A stale installed country, a separate active tree and three lookup levels."""
    package = tmp_path / "installed"
    stale = package / "countries" / "Example" / "_"
    root = tmp_path / "active"
    country, wave = root / "Example" / "_", root / "Example" / "W1" / "_"
    for path in (country, wave, stale):
        path.mkdir(parents=True)
    (package / "framework.py").write_text("df_from_orgfile('test.org')\n", encoding="utf-8")
    (stale / "mapping.py").write_text("code_label_map('stale', [])\n", encoding="utf-8")
    (stale / "data_info.yml").write_text("mapping: [stale, Code, Label]\n", encoding="utf-8")
    (wave / "data_info.yml").write_text("mapping: {1: one}\n", encoding="utf-8")
    for level, label, extra in (
        (package, "global", ""),
        (country, "country", "#+name: split\n| Original Label | Preferred Label |\n|---+---|\n| a | x |\n"),
        (wave, "wave", "#+name: split\n| Code | Label |\n|---+---|\n| 1 | y |\n"),
    ):
        (level / "categorical_mapping.org").write_text(
            f"#+name: scope\n| Code | Label |\n|---+---|\n| 1 | {label} |\n\n{extra}",
            encoding="utf-8",
        )
    monkeypatch.setattr(audit, "_pkg_root", lambda: package)
    monkeypatch.setattr(lt, "global_categorical_level", lambda: package)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(root))
    countries_root.cache_clear()
    catalog._country_dirs.cache_clear()
    try:
        assert countries_root() == root
        yield package, country, wave
    finally:
        countries_root.cache_clear()
        catalog._country_dirs.cache_clear()


def test_explicit_levels_and_external_root(external_config, monkeypatch):
    package, country, wave = external_config
    (wave / "mapping.py").write_text(
        "get_categorical_mapping(tablename='scope', dirs=[], Label='Label')\n"
        "_get_packaged_categorical_mapping(tablename='scope', dirs=['./'], Label='Label')\n"
        "code_label_map('scope', ['../../_/'])\n"
        "def lookup(name, levels=['./']):\n"
        "    return code_label_map(name, levels)\n"
        "lookup('scope', [])\n"
        "lookup('scope', levels=['../../_/'])\n"
        "lookup('scope')\n"
        "code_label_map('scope', computed_levels)\n"
        "def caller():\n"
        "    explicit = []\n"
        "    return lookup('scope', explicit)\n"
        "def named(name='scope'):\n"
        "    return lookup(name, [])\n",
        encoding="utf-8",
    )
    packaged_calls = []
    resolver = lt._get_packaged_categorical_mapping

    def observe(**kwargs):
        packaged_calls.append(kwargs["dirs"])
        return resolver(**kwargs)

    monkeypatch.setattr(lt, "_get_packaged_categorical_mapping", observe)
    res = audit_cascade_call_sites()
    assert packaged_calls == [[str(wave)]]
    assert res["python_files_scanned"] == 2
    assert res["by_func"]["df_from_orgfile"] == 1
    assert res["absent_everywhere_sites"] == res["unreplayed_requests"] == []
    requests = res["checked_requests"]
    assert {r["file"] for r in requests} == {"countries/Example/W1/_/mapping.py"}
    glob = "categorical_mapping.org"
    local = "countries/Example/_/categorical_mapping.org"
    visit = "countries/Example/W1/_/categorical_mapping.org"
    assert {r.get("caller_line", r.get("line")): (r["check"]["selected_level"], r["dirs_source"])
            for r in requests} == {
        1: (glob, "literal"), 2: (visit, "literal"), 3: (local, "literal"),
        6: (glob, "literal"), 7: (local, "literal"), 8: (visit, "literal"),
        9: (visit, "inferred_dynamic"), 12: (glob, "literal"), 14: (glob, "literal"),
    }
    org = audit_cascade_org_corpus()
    assert org["buckets"]["global"]["declared_tables"] == 1
    assert org["buckets"]["unregistered"]["declared_tables"] == 4
    assert org["totals"]["files"] == 3
    yaml = audit_yaml_mappings()
    assert yaml["total_mapping_entries"] == 1 and yaml["categorical_table_refs"] == 0


@pytest.mark.parametrize("body", [
    "code_label_map(table, dirs, value=value)",
    "code_label_map(table, dirs, value)",
    "get_categorical_mapping(tablename=table, dirs=dirs, Label=value)",
    "get_categorical_mapping(tablename=table, dirs=dirs, **{value: value})",
    "_get_packaged_categorical_mapping(tablename=table, dirs=dirs, **{value: value})",
])
def test_bound_columns_override_wrapper_defaults(external_config, body):
    _, _, wave = external_config
    (wave / "mapping.py").write_text(
        f"def lookup(table, value='Label'):\n    return {body}\n"
        "lookup('scope', 'Missing')\n"
        "lookup('scope', value='Missing')\n"
        "lookup('scope', dynamic_value)\n"
        "lookup('scope')\n"
        f"def required(table, value):\n    return {body}\n"
        "required('scope', 'Missing')\n",
        encoding="utf-8",
    )
    res = audit_cascade_call_sites()
    assert res["cascade_call_sites"]["wrapper_expanded_requests"] == 5
    assert res["cascade_call_sites"]["wrapper_expanded_replayed"] == 1
    assert {r["caller_line"] for r in res["missing_column_sites"]} == {3, 4, 9}
    assert all(r["check"]["missing_value_cols"] == ["Missing"] for r in res["missing_column_sites"])
    by_line = {r["caller_line"]: r for r in res["checked_requests"]}
    assert by_line[5]["check"]["status"] == "unresolved_arguments"
    assert by_line[5]["val_cols"] is None
    assert by_line[6]["check"]["replayed_ok"]
    assert by_line[6]["val_cols"] == ["Label"]
    assert res["live_value_fallthroughs"] == []


@pytest.mark.parametrize("key,success", [("Code", False), ("Original Label", True)])
def test_lower_level_must_serve_the_whole_request(external_config, key, success):
    _, country, wave = external_config
    dirs = [str(wave), str(country)]
    request = dict(tablename="split", idxvars=key, dirs=dirs)
    value = "Preferred Label"
    if success:
        assert lt.get_categorical_mapping(**request, **{value: value}) == {"a": "x"}
    else:
        with pytest.raises(KeyError):
            lt.get_categorical_mapping(**request, **{value: value})
    result = audit._check_request_against_rungs(
        tablename="split", fn_arg="categorical_mapping.org", key_cols=[key],
        val_cols=[value], dirs=dirs, func_name="get_categorical_mapping",
    )
    assert result["missing_value_cols"] == [value]
    assert result["silent_value_fallthrough"] is success
    assert result["silent_key_fallthrough"] is success
    assert result["replayed_ok"] is success
    assert result["selected_level"] == ("countries/Example/_/categorical_mapping.org" if success else None)
    explanation = "would silently fall through" if success else "no lower level served"
    with pytest.raises(MissingCategoricalColumnError, match=explanation):
        simulate_missing_column_policy(**request, value_col=value, policy="option_a")
    with pytest.warns(CategoricalMappingWarning, match=explanation):
        if success:
            assert simulate_missing_column_policy(**request, value_col=value, policy="option_b") == {"a": "x"}
        else:
            with pytest.raises(KeyError):
                simulate_missing_column_policy(**request, value_col=value, policy="option_b")


def test_matching_columns_alone_cannot_establish_a_fallback(external_config, monkeypatch):
    package, country, wave = external_config
    with (package / "categorical_mapping.org").open("a", encoding="utf-8") as fh:
        fh.write("\n#+name: split\n| Code | Preferred Label |\n|---+---|\n| 1 | global |\n")
    dirs = [str(wave), str(country)]
    request = dict(
        tablename="split", fn_arg="categorical_mapping.org", key_cols=["Code"],
        val_cols=["Preferred Label"], dirs=dirs, func_name="get_categorical_mapping",
    )
    # The middle rung has the desired value but no Code. Only global qualifies.
    ordinary = audit._check_request_against_rungs(**request)
    assert ordinary["selected_level"] == "categorical_mapping.org"
    assert ordinary["silent_value_fallthrough"]
    with pytest.raises(MissingCategoricalColumnError, match="fall through to categorical_mapping.org"):
        simulate_missing_column_policy(
            tablename="split", dirs=dirs, idxvars="Code", value_col="Preferred Label",
        )

    # A permissive read succeeds with a missing value at the first rung.
    result = lt.get_categorical_mapping(
        tablename="split", dirs=dirs, missing_ok=True, **{"Preferred Label": "Preferred Label"}
    )
    assert len(result) == 1 and pd.isna(result["1"])
    permissive = audit._check_request_against_rungs(**request, options={"missing_ok": True})
    assert permissive["selected_level"] == permissive["first_declaration"]
    assert permissive["replayed_ok"] and not permissive["silent_value_fallthrough"]

    def reject(**kwargs):
        raise KeyError("bad lookup")

    monkeypatch.setattr(lt, "get_categorical_mapping", reject)
    rejected = audit._check_request_against_rungs(**request)
    assert "bad lookup" in rejected["replay_error"]
    assert rejected["selected_level"] is None
    assert not rejected["silent_value_fallthrough"]


@pytest.mark.parametrize("declaration", ["#+name: foo\n", "#+name: foo\n| Code | Label |\n"])
def test_bare_or_header_at_eof_respects_lookup_order(external_config, declaration):
    _, country, wave = external_config
    (wave / "categorical_mapping.org").write_text(
        "#+name: foo\n| Code | Label |\n|---+---|\n| 1 | wave |\n", encoding="utf-8",
    )
    (country / "categorical_mapping.org").write_text(declaration, encoding="utf-8")
    dirs = [str(wave), str(country)]
    request = dict(
        tablename="foo", fn_arg="categorical_mapping.org", key_cols=["Code"],
        val_cols=["Label"], func_name="code_label_map",
    )
    assert lt.code_label_map("foo", dirs, value="Label")["1"] == "wave"
    shadowed = audit._check_request_against_rungs(**request, dirs=dirs)
    assert shadowed["declaring_rung_count"] == 2
    assert shadowed["replayed_ok"]
    assert shadowed["selected_level"] == "countries/Example/W1/_/categorical_mapping.org"

    with pytest.raises(lt.EmptyCategoricalTableError):
        lt.code_label_map("foo", dirs[::-1], value="Label")
    first = audit._check_request_against_rungs(**request, dirs=dirs[::-1])
    assert first["status"] == "declared_empty"
    assert first["replay_error_type"] == "EmptyCategoricalTableError"
    assert first["selected_level"] is None and not first["replayed_ok"]

    lower = audit._check_request_against_rungs(**{**request, "val_cols": ["Missing"]}, dirs=dirs)
    assert lower["replay_error_type"] == "EmptyCategoricalTableError"
    assert lower["selected_level"] is None and not lower["silent_value_fallthrough"]
    kwargs = dict(tablename="foo", dirs=dirs, idxvars="Code", value_col="Missing")
    with pytest.raises(MissingCategoricalColumnError, match="no lower level served"):
        simulate_missing_column_policy(**kwargs, policy="option_a")
    with pytest.warns(CategoricalMappingWarning, match="no lower level served"):
        with pytest.raises(lt.EmptyCategoricalTableError):
            simulate_missing_column_policy(**kwargs, policy="option_b")


def test_lookup_conflicts_stay_loud(external_config):
    _, country, wave = external_config
    extra = wave / "categorical_mapping"
    extra.mkdir()
    (extra / "dup.org").write_text(
        "#+name: scope\n| Code | Label |\n|---+---|\n| 1 | duplicate |\n", encoding="utf-8",
    )
    with pytest.raises(lt.CategoricalMappingConflictError):
        audit._check_request_against_rungs(
            tablename="scope", fn_arg="categorical_mapping.org", key_cols=["Code"],
            val_cols=["Label"], dirs=[str(wave), str(country)], func_name="code_label_map",
        )


@pytest.fixture
def column_gap(external_config):
    _, country, wave = external_config
    for level, value in ((wave, "Label"), (country, "Missing")):
        (level / "categorical_mapping.org").write_text(
            f"#+name: foo\n| Code | {value} |\n|---+---|\n| 1 | {value} |\n", encoding="utf-8",
        )
    return wave / "mapping.py", [str(wave), str(country)]


def test_source_order_for_direct_calls_wrapper_callers_and_defaults(column_gap):
    script, dirs = column_gap
    script.write_text(
        "dirs = ['./', '../../_/']\n"
        "value = 'Missing'\n"
        "code_label_map('foo', dirs, value=value)\n"
        "def direct(col=value):\n"
        "    return code_label_map('foo', dirs, value=col)\n"
        "def current():\n"
        "    return code_label_map('foo', dirs, value=value)\n"
        "direct(value)\n"
        "current()\n"
        "value = 'Label'\n"
        "code_label_map('foo', dirs, value=value)\n"
        "direct(value)\n"
        "current()\n"
        "direct()\n",
        encoding="utf-8",
    )
    result = audit_cascade_call_sites()
    requests = {r.get("caller_line", r.get("line")): r for r in result["checked_requests"]}
    assert len(requests) == len(result["checked_requests"]) == 7
    assert requests.keys() == {3, 8, 9, 11, 12, 13, 14}
    for line, r in requests.items():
        fallthrough = line in {3, 8, 9, 14}
        value = "Missing" if fallthrough else "Label"
        assert lt.code_label_map("foo", dirs, value=value)["1"] == value
        assert r["val_cols"] == [value]
        assert r["check"]["replayed_ok"] and r["check"]["silent_value_fallthrough"] is fallthrough
        level = "Example" if fallthrough else "Example/W1"
        assert r["check"]["selected_level"] == f"countries/{level}/_/categorical_mapping.org"
    assert len(result["live_value_fallthroughs"]) == 4


def test_wrapper_binds_local_dictionary_and_extra_keywords(column_gap):
    script, dirs = column_gap
    script.write_text(
        "dirs = ['./', '../../_/']\n"
        "def lookup(value='Label'):\n"
        "    opts = {'shown': value}\n"
        "    return get_categorical_mapping(tablename='foo', dirs=dirs, **opts)\n"
        "lookup('Missing')\n"
        "lookup('Label')\n"
        "def forward(**cols):\n"
        "    return get_categorical_mapping(tablename='foo', dirs=dirs, **cols)\n"
        "forward(shown='Missing')\n"
        "forward(shown='Label')\n",
        encoding="utf-8",
    )
    result = audit_cascade_call_sites()
    assert result["cascade_call_sites"]["wrapper_expanded_requests"] == 4
    assert result["cascade_call_sites"]["country_static_checked"] == 0
    assert {r["caller_line"] for r in result["live_value_fallthroughs"]} == {5, 9}
    assert {r["caller_line"] for r in result["checked_requests"]} == {5, 6, 9, 10}
    for r in result["checked_requests"]:
        lower = r["caller_line"] in {5, 9}
        value = "Missing" if lower else "Label"
        assert lt.get_categorical_mapping(tablename="foo", dirs=dirs, shown=value) == {"1": value}
        assert r["val_cols"] == [value] and r["check"]["replayed_ok"]
        level = "Example" if lower else "Example/W1"
        assert r["check"]["selected_level"] == f"countries/{level}/_/categorical_mapping.org"


def test_common_computed_directories_keep_their_provenance(external_config):
    _, _, wave = external_config
    (wave / "mapping.py").write_text(
        "def lookup(dirs=None):\n"
        "    opts = {} if dirs is None else {'dirs': [str(d) for d in dirs]}\n"
        "    return get_categorical_mapping(tablename='scope', out='Label', **opts)\n"
        "lookup([root, local])\n"
        "lookup([first, second])\n"
        "def dynamic(table):\n"
        "    return code_label_map(table, ['./'])\n"
        "dynamic('scope')\n"
        "dynamic(opaque_table)\n",
        encoding="utf-8",
    )
    res = audit_cascade_call_sites()
    assert res["dirs_sources"] == {"inferred_dynamic": 1, "literal": 1}
    common, expanded = res["checked_requests"]
    assert common["caller_lines"] == [4, 5]
    assert common["dirs_source"] == "inferred_dynamic"
    assert common["val_cols"] == ["Label"] and common["check"]["replayed_ok"]
    assert expanded["caller_line"] == 8 and expanded["check"]["replayed_ok"]
    assert [r["caller_line"] for r in res["unknown_wrapper_callers"]] == [9]


def test_computed_search_path_only_estimates_fallthrough(column_gap):
    script, _ = column_gap
    script.write_text("code_label_map('foo', computed_paths, value='Missing')\n", encoding="utf-8")
    res = audit_cascade_call_sites()
    assert res["live_value_fallthroughs"] == res["live_key_fallthroughs"] == []
    (estimated,) = res["inferred_fallthroughs"]
    assert estimated["dirs_source"] == "inferred_dynamic"
    assert estimated["check"]["silent_value_fallthrough"]
    assert res["missing_column_sites"] == [estimated]


def test_same_named_local_wrappers_keep_their_own_callers(column_gap):
    script, _ = column_gap
    script.write_text(
        "dirs = ['./', '../../_/']\n"
        "def first():\n"
        "    def lookup(value):\n"
        "        return code_label_map('foo', dirs, value=value)\n"
        "    lookup('Missing')\n"
        "def second():\n"
        "    def lookup(value):\n"
        "        return code_label_map('foo', dirs, value=value)\n"
        "    lookup('Label')\n",
        encoding="utf-8",
    )
    res = audit_cascade_call_sites()
    assert {r["line"]: r["caller_lines"] for r in res["checked_requests"]} == {4: [5], 8: [9]}
    assert [r["line"] for r in res["live_value_fallthroughs"]] == [4]


def test_dynamic_option_and_key_as_value(column_gap):
    script, dirs = column_gap
    script.write_text(
        "dirs = ['./', '../../_/']\n"
        "get_categorical_mapping(tablename='foo', dirs=dirs, out='Missing', missing_ok=unknown)\n"
        "get_categorical_mapping(tablename='foo', dirs=dirs, out='Code')\n",
        encoding="utf-8",
    )
    args = dict(tablename="foo", dirs=dirs)
    assert lt.get_categorical_mapping(**args, out="Missing", missing_ok=False) == {"1": "Missing"}
    assert pd.isna(lt.get_categorical_mapping(**args, out="Missing", missing_ok=True)["1"])
    assert lt.get_categorical_mapping(**args, out="Code")
    result = audit_cascade_call_sites()
    assert result["live_value_fallthroughs"] == result["live_key_fallthroughs"] == []
    unknown, alias = result["checked_requests"]
    assert result["unreplayed_requests"] == [unknown]
    assert unknown["check"]["status"] == "unresolved_arguments"
    assert unknown["check"]["unresolved_options"] == ["missing_ok"]
    assert unknown["check"]["selected_level"] is None
    assert alias["check"]["replayed_ok"]
    assert alias["check"]["selected_level"] == "countries/Example/W1/_/categorical_mapping.org"
    expected = lt.get_categorical_mapping(**args, out="Code")
    for policy in ("baseline", "option_a", "option_b"):
        assert simulate_missing_column_policy(
            **args, idxvars="Code", value_col="Code", policy=policy,
        ) == expected


def _mapping_entries(doc):
    if isinstance(doc, dict):
        for key, value in doc.items():
            if key in {"mapping", "mappings"}:
                yield value
            yield from _mapping_entries(value)
    elif isinstance(doc, list):
        for value in doc:
            yield from _mapping_entries(value)


@pytest.mark.parametrize("case", ["gap", "complete", "orphan"])
def test_shared_wave_folder_uses_visits_and_never_inherits_country_by_accident(
    external_config, monkeypatch, case,
):
    _, country, wave = external_config
    declaration = "mapping: [foo, Code, Label]\n"
    (wave / "data_info.yml").write_text(declaration, encoding="utf-8")
    (country / "data_scheme.yml").write_text(declaration, encoding="utf-8")
    visits = ["Spring", "Autumn"]
    folder = "elsewhere" if case == "orphan" else wave.parent.name
    requested = []

    class Example:
        waves = visits
        wave_folder_map = dict.fromkeys(visits, folder)
        categorical_mapping = {"foo": pd.DataFrame({"Code": [1], "Label": ["country"]})}

        def __getitem__(self, visit):
            requested.append(visit)
            column = "Label" if case == "complete" else "Other"
            tables = {"foo": pd.DataFrame({"Code": [1], column: [visit]})}
            return SimpleNamespace(categorical_mapping=tables)

    monkeypatch.setattr(audit, "ll", SimpleNamespace(Country=lambda *args, **kw: Example()))
    res = audit_yaml_mappings()
    assert res["yaml_parse_errors"] == []
    assert res["categorical_table_refs"] == res["total_mapping_entries"] == 2
    expected = set() if case == "orphan" else set(visits)
    assert Counter(requested) == Counter(expected)
    assert Counter((r["wave_folder"], r["wave"]) for r in res["resolved_scopes"]) == Counter(
        [(None, None)] + [("W1", visit) for visit in expected]
    )
    assert [r["wave_folder"] for r in res["orphaned_wave_refs"]] == (["W1"] if case == "orphan" else [])
    if case == "gap":
        assert Counter(r["wave"] for r in res["issues"]) == Counter(visits)
        for issue in res["issues"]:
            assert issue["kind"] == "missing_column_or_empty"
            assert issue["columns"] == ["Code", "Other"]
            assert issue["wave_folder"] == "W1"
    else:
        assert res["issues"] == []


def test_part_b_full_corpus_yaml_mappings_clean(catalogue):
    """Check physical YAML counts and visits from independently resolved Wave paths."""
    res = audit_yaml_mappings()
    assert res["yaml_parse_errors"] == []
    entries = 0
    by_table = Counter()
    by_bucket = Counter()
    scopes = Counter()
    for pattern in ("data_info.yml", "data_scheme.yml"):
        for path in COUNTRIES.rglob(pattern):
            country = path.relative_to(COUNTRIES).parts[0]
            with path.open(encoding="utf-8") as fh:
                data = cmod.load_yaml(fh)
            for entry in _mapping_entries(data):
                entries += 1
                if not isinstance(entry, list):
                    continue
                # Single triplet, or a sequence of triplets.
                groups = [x for x in entry if isinstance(x, list)] or [entry]
                for spec in groups:
                    if len(spec) >= 3:
                        by_table[spec[0]] += 1
                        by_bucket["isa8" if country in ISA_COUNTRIES else "non_isa"] += 1
                        c = catalogue[country]
                        if path.parent == c.file_path / "_":
                            visits = [None]
                        else:
                            visits = [w for w in c.waves if path.parent == c[w].file_path / "_"]
                        assert visits, path
                        for visit in visits:
                            scopes[(path.relative_to(COUNTRIES).as_posix(), *spec[:3], visit)] += 1
    assert res["total_mapping_entries"] == entries
    assert res["categorical_table_refs"] == sum(by_table.values())
    assert res["isa8_refs"] == by_bucket["isa8"]
    assert res["non_isa_refs"] == by_bucket["non_isa"]
    assert res["by_table"] == dict(by_table)
    assert res["orphaned_wave_refs"] == []
    assert Counter(
        (r["file"], r["table"], r["key_col"], r["val_col"], r["wave"])
        for r in res["resolved_scopes"]
    ) == scopes
    assert res["issues"] == []


def test_part_b_multi_level_shadows_and_latent_column_gaps(catalogue):
    """Compare raw declarations and keep the 13 known column gaps explicit."""
    res = audit_multi_level_shadows()

    def names(level):
        return {name.lower() for name in _declared_tables(level)}

    global_names = names(PKG_ROOT)
    shadows = set()
    for country, c in catalogue.items():
        local = names(c.file_path / "_")
        shadows.update(("country->global", country, None, t) for t in local & global_names)
        for w in c.waves:
            folder = c[w].wave_folder
            wave = names(c[w].file_path / "_")
            shadows.update(("wave->country", country, folder, t) for t in wave & local)
            shadows.update(("wave->global", country, folder, t) for t in wave & global_names)
    assert res["total_shadows"] == len(shadows)
    assert {
        (s["kind"], s["country"], s["wave_folder"], s["table"].lower())
        for s in res["shadows"]
    } == shadows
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


def _import_closures(catalogue, monkeypatch):
    """Observe the real registry walk, independent of the audit's AST resolver."""
    normalize = br._norm
    visited = set()
    closures = {}

    def record(fn):
        visited.add(f"{fn.__module__}.{fn.__qualname__}")
        return normalize(fn)

    def scan(root):
        # Several logical waves can share a physical folder. Bypass the public
        # memo so earlier calls in the suite cannot hide the dependency walk.
        if root not in closures:
            visited.clear()
            paths = tuple(sorted((root / "_").glob("*.py")))
            br.framework_imports_fingerprint.__wrapped__(paths)
            closures[root] = frozenset(visited)
        return closures[root]

    with monkeypatch.context() as m:
        m.setattr(br, "_norm", record)
        by_country = {name: scan(c.file_path) for name, c in catalogue.items()}
        by_wave = {
            (name, w): scan(c[w].file_path)
            for name, c in catalogue.items() for w in c.waves
        }
    return by_country, by_wave


def test_part_c_cache_hash_closure_probe_counts(catalogue, monkeypatch):
    """Check closure reachability only for the wave cells that have a hash."""
    res = probe_categorical_cache_hash_closures()
    sizes = {name: len(c.data_scheme) for name, c in catalogue.items()}
    tables = sum(sizes.values())
    wave_tables = sum(sizes[name] * len(c.waves) for name, c in catalogue.items())
    assert res["registered_countries"] == len(catalogue)
    assert res["total_country_tables"] == tables
    assert res["total_wave_tables"] == wave_tables
    assert res["measurement"] == "static_closure_reachability"
    unconfigured = {
        (cn, w) for cn, c in catalogue.items() for w in c.waves
        if not (c[w].file_path / "_").is_dir()
    }
    assert sorted(res["unhashable_waves"]) == sorted(unconfigured)
    for cn, w in unconfigured:
        c = catalogue[cn]
        for table in c.data_scheme:
            assert c[w]._input_hash(table) is None, (cn, w, table)
    eligible = wave_tables - sum(sizes[cn] for cn, _ in unconfigured)
    assert res["eligible_wave_tables"] == eligible

    calls = res["callables"]
    # The read-time loader and merger are in every build-transform closure.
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
        assert entry["country_tables_moved"] == tables, qname
        assert entry["wave_tables_moved"] == eligible, qname

    # These functions move keys only through imports. A country uses all its
    # wave scripts. A wave uses the country scripts and its own folder alone.
    by_country, by_wave = _import_closures(catalogue, monkeypatch)
    affected = {}
    for target in (
        "lsms_library.local_tools.get_categorical_mapping",
        "lsms_library.local_tools.code_label_map",
        "lsms_library.local_tools._raise_if_declared_empty",
        "lsms_library.country.Country._apply_categorical_mappings",
    ):
        entry = calls[target]
        assert entry["in_build_transforms"] is False, target
        direct = {cn for cn, names in by_country.items() if target in names}
        wave_hits = {key for key, names in by_wave.items() if target in names}
        countries = direct | {cn for cn, _ in wave_hits}
        assert countries, target
        expected = sum(sizes[cn] for cn in countries)
        covered = {key for key in by_wave if key[0] in direct or key in wave_hits}
        expected_waves = sum(sizes[cn] for cn, _ in covered - unconfigured)
        assert entry["country_py_dirs"] == len(direct), target
        assert entry["wave_py_dirs"] == len(wave_hits), target
        assert entry["countries_fw_only"] == sorted(countries), target
        assert entry["country_tables_moved"] == entry["country_tables_fw_only"] == expected, target
        assert entry["wave_tables_moved"] == entry["wave_tables_fw_only"] == expected_waves, target
        affected[target.rsplit(".", 1)[1]] = countries
    assert affected["_raise_if_declared_empty"] >= affected["get_categorical_mapping"] | affected["code_label_map"]

    # Only pure post-read helpers have 0 hash movement
    for qname in (
        "lsms_library.country.Country._unit_kg_factors",
        "lsms_library.country.Country._market_lookup",
    ):
        assert calls[qname]["in_build_transforms"] is False
        assert calls[qname]["country_tables_moved"] == 0
        assert calls[qname]["wave_tables_moved"] == 0


def test_country_import_cannot_move_an_unconfigured_wave(tmp_path, monkeypatch):
    """A country import reaches its configured child only."""
    (tmp_path / "_").mkdir()
    (tmp_path / "configured" / "_").mkdir(parents=True)
    (tmp_path / "_" / "helper.py").write_text(
        "from lsms_library.local_tools import code_label_map\n", encoding="utf-8"
    )

    class Example:
        file_path = tmp_path
        waves = ("configured", "unwired")
        data_scheme = ("example",)

        def __getitem__(self, wave):
            return SimpleNamespace(file_path=tmp_path / wave)

    monkeypatch.setattr(audit, "ll", SimpleNamespace(
        countries=lambda: ["Example"], Country=lambda *args, **kwargs: Example()
    ))
    result = probe_categorical_cache_hash_closures()
    assert result["total_wave_tables"] == 2
    assert result["eligible_wave_tables"] == 1
    assert result["unhashable_waves"] == [("Example", "unwired")]
    lookup = result["callables"]["lsms_library.local_tools.code_label_map"]
    assert lookup["wave_tables_moved"] == lookup["wave_tables_fw_only"] == 1
    assert result["callables"]["lsms_library.local_tools.load_categorical_level"]["wave_tables_moved"] == 1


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
    installed = {p for p in PKG_ROOT.rglob("*.py") if not p.is_relative_to(PKG_ROOT / "countries")}
    for py_path in sorted(installed.union(COUNTRIES.rglob("*.py"))):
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
