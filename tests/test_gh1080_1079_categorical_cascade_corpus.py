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

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry as br
from lsms_library import _categorical_cascade_corpus_audit as audit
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


COUNTRIES = PKG_ROOT / "countries"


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
    files = set(PKG_ROOT.rglob("*.py")) - {PKG_ROOT / "_categorical_cascade_corpus_audit.py"}
    targets = {"get_categorical_mapping", "_get_packaged_categorical_mapping", "code_label_map"}
    others = {"df_from_orgfile", "all_dfs_from_orgfile", "load_categorical_level", "df_data_grabber"}
    calls, buckets, counts = Counter(), Counter(), Counter()
    for path in sorted(files):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        parts = path.relative_to(PKG_ROOT).parts
        bucket = "framework"
        if parts[0] == "countries":
            bucket = "isa8" if parts[1] in ISA_COUNTRIES else "non_isa"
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
                        isinstance(literal(argument(c, idx, tbl.id)), str)
                        for c in sites if name(c) == wrapper.name
                    )
    return len(files), calls, buckets, counts


def test_part_b_full_corpus_ast_call_sites_and_zero_fallthrough():
    """Cover every current call site and preserve the known replay boundaries."""
    res = audit_cascade_call_sites()
    files, calls, buckets, counts = _python_census()
    assert res["python_files_scanned"] == files
    assert res["total_target_call_sites"] == sum(calls.values())
    assert res["by_func"] == dict(calls)
    assert res["by_bucket_func"] == dict(buckets)

    # Two dynamic key expressions and three dynamic value expressions.
    # Pin their identities, so a different skipped request cannot take a place.
    expected_static = {
        ("countries/Malawi/_/malawi.py", "harmonize_food"),
        ("countries/Tanzania/_/tanzania.py", "harmonize_species"),
    }
    expected_wrapped = {
        ("countries/Burkina_Faso/2021-22/_/market_prices.py", "table", name)
        for name in ("market_price_units", "harmonize_food", "market_price_food")
    }
    cs = res["cascade_call_sites"]
    counts["country_static_replayed"] = counts["country_static_checked"] - len(expected_static)
    counts["wrapper_expanded_replayed"] = counts["wrapper_expanded_requests"] - len(expected_wrapped)
    assert cs == dict(counts)
    skipped = res["unreplayed_requests"]
    assert len(skipped) == len(expected_static) + len(expected_wrapped)
    assert {
        (r["file"], r["tablename"]) for r in skipped if "wrapper" not in r
    } == expected_static
    assert {
        (r["file"], r["wrapper"], r["tablename"]) for r in skipped if "wrapper" in r
    } == expected_wrapped
    for r in skipped:
        assert r["check"]["status"] == "resolved", r
        assert r["check"]["replay_error"] is None, r
        if "wrapper" in r:
            assert (r["key_cols"], r["val_cols"]) == (["Original Label"], [])
        else:
            assert (r["key_cols"], r["val_cols"]) == (None, ["Preferred Label"])

    assert res["live_value_fallthroughs"] == []
    assert res["live_key_fallthroughs"] == []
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


def _mapping_entries(doc):
    if isinstance(doc, dict):
        for key, value in doc.items():
            if key in {"mapping", "mappings"}:
                yield value
            yield from _mapping_entries(value)
    elif isinstance(doc, list):
        for value in doc:
            yield from _mapping_entries(value)


def test_part_b_full_corpus_yaml_mappings_clean():
    """Match every YAML mapping against the files in the installed package."""
    res = audit_yaml_mappings()
    assert res["yaml_parse_errors"] == []
    entries = 0
    by_table = Counter()
    by_bucket = Counter()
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
    assert res["total_mapping_entries"] == entries
    assert res["categorical_table_refs"] == sum(by_table.values())
    assert res["isa8_refs"] == by_bucket["isa8"]
    assert res["non_isa_refs"] == by_bucket["non_isa"]
    assert res["by_table"] == dict(by_table)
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
    """Check precise movement on the live country by table by wave grid."""
    res = probe_categorical_cache_hash_closures()
    sizes = {name: len(c.data_scheme) for name, c in catalogue.items()}
    tables = sum(sizes.values())
    wave_tables = sum(sizes[name] * len(c.waves) for name, c in catalogue.items())
    assert res["registered_countries"] == len(catalogue)
    assert res["total_country_tables"] == tables
    assert res["total_wave_tables"] == wave_tables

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
        assert entry["wave_tables_moved"] == wave_tables, qname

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
        expected_waves = sum(sizes[cn] for cn, _ in covered)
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
