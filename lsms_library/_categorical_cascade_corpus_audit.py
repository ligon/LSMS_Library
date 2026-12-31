"""Read-only full-corpus categorical cascade census & blast-radius audit (GH #1080, #1079).

This module is intentionally **unimported** by runtime builders (``__init__.py``,
``country.py``, ``local_tools.py``, ``transformations.py``, ``_build_registry.py``,
country modules, and wave scripts) so that auditing the full corpus and simulating
read-time / cascade policy options moves **0** cache hashes and leaves all runtime
behaviour unchanged.

Scope (100% source-free -- inspects configured Org mapping tables, YAML
``mapping:``/``mappings:`` declarations, Python AST call sites, read-time
``Country``/``Wave`` categorical resolvers, and ``_build_registry`` closures without
reading any DVC microdata blob):

- **Part A (GH #1080)**: Full-corpus census across the cross-country global level,
  the registered ISA and non-ISA countries, and the unregistered
  directories under ``countries_root()`` (plus non-cascade country ``.org`` files
  such as ``unit_labels.org`` / ``units.org``).  Detects zero-row tables, bare
  ``#+name:`` blocks, all-null/separator-only tables, within-file duplicate
  ``#+name:`` declarations, ``#+tblname:`` declarations, and unnamed Org tables,
  and exercises ``Country.categorical_mapping`` / ``Wave.categorical_mapping`` across
  every registered country and declared wave. A loader conflict may abort
  the census before raw duplicate counts are available.
- **Part B (GH #1079)**: AST scan of installed framework Python and the
  configured country scripts, plus a sanctioned ``country.load_yaml`` scan of every
  ``data_info.yml`` / ``data_scheme.yml``, resolving direct static calls,
  wrapper-expanded calls, YAML ``mapping:``/``mappings:`` list references, and
  every multi-level table shadow (``wave->country``, ``wave->global``,
  ``country->global``). Replays check candidate requests for silent column
  fallthrough, including estimates when the actual directories are unknown.
- **Part C (GH #1080 & #1079)**: Static cache-hash closure reachability over
  ``_build_registry._BUILD_TRANSFORMS`` and ``framework_imports_fingerprint`` across
  all registered countries, tables, and waves, plus pure read-only Option (a)
  refusal vs Option (b) warning policy prototypes for empty read-time tables and
  non-empty cascade tables lacking a requested value or key column.
"""
from __future__ import annotations

import ast
import importlib
import warnings
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import pandas as pd

import lsms_library as ll
from lsms_library import _build_registry as br
from lsms_library import country as cmod
from lsms_library import local_tools as lt
from lsms_library.paths import countries_root

#: The 8 LSMS-ISA countries covered by the original 2026-11-26 scan.
ISA_COUNTRIES: tuple[str, ...] = (
    "Burkina_Faso",
    "Ethiopia",
    "Malawi",
    "Mali",
    "Niger",
    "Nigeria",
    "Tanzania",
    "Uganda",
)
_ISA_SET: frozenset[str] = frozenset(ISA_COUNTRIES)

#: Non-cascade country ``.org`` files known to be encoded in ISO-8859-1.
_NON_UTF8_NON_CASCADE_ENCODINGS: dict[str, str] = {
    "GhanaSPS/_/units.org": "ISO-8859-1",
    "Senegal/_/units.org": "ISO-8859-1",
}

#: Pure documentation filenames skipped when scanning non-cascade ``.org`` files.
_DOC_ORG_FILENAMES: frozenset[str] = frozenset({
    "CONTENTS.org",
    "LICENSE.org",
    "SOURCE.org",
    "README.org",
})

#: Target Python callables inspected in Part B's AST census.
AST_TARGET_CALLABLES: frozenset[str] = frozenset({
    "get_categorical_mapping",
    "_get_packaged_categorical_mapping",
    "code_label_map",
    "df_from_orgfile",
    "all_dfs_from_orgfile",
    "load_categorical_level",
    "df_data_grabber",
})

_CASCADE_CALLABLES: frozenset[str] = frozenset({
    "get_categorical_mapping",
    "_get_packaged_categorical_mapping",
    "code_label_map",
})

#: Categorical callables audited in Part C's cache-hash closure probe.
CACHE_PROBE_CALLABLES: tuple[str, ...] = (
    "lsms_library.local_tools.load_categorical_level",
    "lsms_library.local_tools.get_categorical_mapping",
    "lsms_library.local_tools._get_categorical_mapping",
    "lsms_library.local_tools._get_packaged_categorical_mapping",
    "lsms_library.local_tools.code_label_map",
    "lsms_library.local_tools.df_from_orgfile",
    "lsms_library.local_tools.all_dfs_from_orgfile",
    "lsms_library.local_tools._all_dfs_from_org_lines",
    "lsms_library.local_tools._raise_if_declared_empty",
    "lsms_library.local_tools.categorical_mapping_files",
    "lsms_library.local_tools.categorical_level_table_file",
    "lsms_library.local_tools._org_declares_table",
    "lsms_library.local_tools.df_data_grabber",
    "lsms_library.country.Country.categorical_mapping",
    "lsms_library.country.Wave.categorical_mapping",
    "lsms_library.country._merge_categorical_tables",
    "lsms_library.country._row_union_categorical",
    "lsms_library.country._categorical_key_column",
    "lsms_library.country.Country._apply_categorical_mappings",
    "lsms_library.country.Country._unit_kg_factors",
    "lsms_library.country.Country._market_lookup",
)

_UNRESOLVED = object()


# ---------------------------------------------------------------------------
# Prototype exceptions & warnings for Part C policy comparison (unwired)
# ---------------------------------------------------------------------------


class MissingCategoricalColumnError(RuntimeError):
    """Prototype Option (a) error for GH #1079: a declared non-empty categorical
    table at a higher rung lacks a requested key or value column.

    Subclasses ``RuntimeError`` (not ``KeyError`` / ``ValueError``) so cascade
    rung loops cannot catch it as 'absent' and silently fall through.
    """


class CategoricalMappingWarning(UserWarning):
    """Prototype Option (b) warning for GH #1080 / #1079: loud disclosure when
    an empty declared table is skipped at read-time or a non-empty table lacking
    a requested column falls through to a lower cascade rung.
    """


# ---------------------------------------------------------------------------
# Part A -- Full-Corpus Org & Read-Time Resolver Census (GH #1080)
# ---------------------------------------------------------------------------


def _pkg_root() -> Path:
    return Path(ll.__file__).resolve().parent


def _source_id(path: Path) -> str:
    """A stable identifier when country configuration lives outside the package."""
    path = path.resolve()
    root = countries_root().resolve()
    if path.is_relative_to(root):
        return (Path("countries") / path.relative_to(root)).as_posix()
    if path.is_relative_to(_pkg_root()):
        return path.relative_to(_pkg_root()).as_posix()
    return path.as_posix()  # caller-provided synthetic lookup level


def _scan_org_structure(path: Path, *, encoding: str = "utf-8") -> dict[str, Any]:
    """Inspect raw Org lines for ``#+name:``, ``#+tblname:``, and unnamed tables."""
    lines = path.read_text(encoding=encoding).splitlines()
    declared: list[tuple[int, str, bool]] = []
    tblnames: list[tuple[int, str, bool]] = []
    unnamed_tables: list[tuple[int, str]] = []

    in_block = False
    for idx, raw in enumerate(lines, 1):
        s = raw.strip()
        sl = s.lower()
        if sl.startswith("#+begin_example") or sl.startswith("#+begin_src"):
            in_block = True
            continue
        if sl.startswith("#+end_example") or sl.startswith("#+end_src"):
            in_block = False
            continue
        if sl.startswith("#+name:"):
            declared.append((idx, s.split(":", 1)[1].strip(), in_block))
        elif sl.startswith("#+tblname:"):
            tblnames.append((idx, s.split(":", 1)[1].strip(), in_block))

    i = 0
    while i < len(lines):
        s = lines[i].strip()
        if s.startswith("|"):
            j = i - 1
            has_name = False
            while j >= 0 and lines[j].strip().startswith("#+"):
                jl = lines[j].strip().lower()
                if jl.startswith("#+name:") or jl.startswith("#+tblname:"):
                    has_name = True
                j -= 1
            if not has_name:
                unnamed_tables.append((i + 1, s[:80]))
            while i < len(lines) and lines[i].strip().startswith("|"):
                i += 1
            continue
        i += 1

    seen_names: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for lineno, name, _ in declared:
        seen_names[name.lower()].append((lineno, name))
    duplicates = [
        {"key": k, "occurrences": occs}
        for k, occs in sorted(seen_names.items())
        if len(occs) > 1
    ]

    return {
        "declared": declared,
        "tblnames": tblnames,
        "unnamed_tables": unnamed_tables,
        "duplicates": duplicates,
    }


def _is_all_null_frame(df: pd.DataFrame) -> bool:
    """True if every cell in a non-empty frame is NA or blank whitespace."""
    if df.shape[0] == 0 or df.shape[1] == 0:
        return False
    if df.dropna(how="all").empty:
        return True
    non_blank = df.map(
        lambda x: not (pd.isna(x) or (isinstance(x, str) and x.strip() == ""))
    )
    return not bool(non_blank.any().any())


def _enumerate_country_levels(country_names: list[str]) -> list[tuple[str, str | None, Path]]:
    croot = countries_root().resolve()
    levels: list[tuple[str, str | None, Path]] = []
    for cname in country_names:
        cdir = croot / cname
        if (cdir / "_").is_dir():
            levels.append((cname, None, cdir / "_"))
        for wdir in sorted(cdir.iterdir()):
            if (
                wdir.is_dir()
                and wdir.name != "_"
                and not wdir.name.startswith(".")
                and (wdir / "_").is_dir()
            ):
                levels.append((cname, wdir.name, wdir / "_"))
    return levels


def audit_cascade_org_corpus() -> dict[str, Any]:
    """Run the Part A census across global, ISA-8, non-ISA registered, and unregistered levels."""
    croot = countries_root().resolve()
    reg_countries = sorted(ll.countries())
    reg_set = set(reg_countries)
    all_country_dirs = sorted(
        p.name for p in croot.iterdir() if p.is_dir() and not p.name.startswith(".")
    )
    isa_reg = sorted(reg_set & _ISA_SET)
    non_isa_reg = [c for c in reg_countries if c not in _ISA_SET]
    unregistered = [c for c in all_country_dirs if c not in reg_set]

    buckets_spec: list[tuple[str, list[tuple[str | None, str | None, Path]]]] = [
        ("global", [(None, None, lt.global_categorical_level().resolve())]),
        ("isa8", _enumerate_country_levels(isa_reg)),
        ("non_isa_registered", _enumerate_country_levels(non_isa_reg)),
        ("unregistered", _enumerate_country_levels(unregistered)),
    ]

    bucket_stats: dict[str, dict[str, Any]] = {}
    all_zero_row: list[dict[str, Any]] = []
    all_bare_name: list[dict[str, Any]] = []
    all_all_null: list[dict[str, Any]] = []
    all_duplicates: list[dict[str, Any]] = []
    all_tblnames: list[dict[str, Any]] = []
    all_unnamed_tables: list[dict[str, Any]] = []

    for bname, levels in buckets_spec:
        files_count = 0
        declared_count = 0
        all_dfs_count = 0
        tblname_count = 0
        b_dups = 0
        b_zero = 0
        b_bare = 0
        b_null = 0
        b_unnamed_files = 0
        b_unnamed_tables = 0

        for cname, wname, lvl in levels:
            cm_files = lt.categorical_mapping_files(lvl)
            files_count += len(cm_files)
            # Also confirm load_categorical_level parses cleanly with no conflict
            loaded_level = lt.load_categorical_level(lvl)
            for f in cm_files:
                rel = _source_id(f)
                struct = _scan_org_structure(f, encoding="utf-8")
                declared = struct["declared"]
                declared_count += len(declared)
                tblname_count += len(struct["tblnames"])
                for lineno, tname, in_blk in struct["tblnames"]:
                    all_tblnames.append({
                        "bucket": bname, "country": cname, "wave": wname,
                        "file": rel, "line": lineno, "name": tname, "in_block": in_blk,
                    })
                if struct["unnamed_tables"]:
                    b_unnamed_files += 1
                    b_unnamed_tables += len(struct["unnamed_tables"])
                    all_unnamed_tables.append({
                        "bucket": bname,
                        "country": cname,
                        "wave": wname,
                        "file": rel,
                        "lines": [ln for ln, _ in struct["unnamed_tables"]],
                        "count": len(struct["unnamed_tables"]),
                    })
                for dup in struct["duplicates"]:
                    b_dups += 1
                    all_duplicates.append({
                        "bucket": bname, "country": cname, "wave": wname,
                        "file": rel, **dup,
                    })

                with warnings.catch_warnings(record=True):
                    warnings.simplefilter("always")
                    adf = lt.all_dfs_from_orgfile(f, encoding="utf-8")
                all_dfs_count += len(adf)

                for lineno, name, _ in declared:
                    try:
                        with warnings.catch_warnings(record=True):
                            warnings.simplefilter("always")
                            df1 = lt.df_from_orgfile(f, name=name, encoding="utf-8")
                        r1, c1 = df1.shape
                        err1 = None
                    except IndexError as exc:
                        df1 = pd.DataFrame()
                        r1, c1 = 0, 0
                        err1 = f"IndexError: {exc}"
                    df2 = adf.get(name)
                    r2, c2 = df2.shape if df2 is not None else (-1, -1)
                    # Cross-check against load_categorical_level
                    loaded_df = loaded_level.get(name)
                    assert loaded_df is not None, f"{rel}: {name} missing from load_categorical_level"
                    if r1 == 0 or r2 == 0:
                        b_zero += 1
                        all_zero_row.append({
                            "bucket": bname, "country": cname, "wave": wname,
                            "file": rel, "line": lineno, "name": name,
                            "df_from_orgfile_shape": (r1, c1),
                            "all_dfs_shape": (r2, c2),
                            "error": err1,
                        })
                    if c1 == 0 or c2 == 0 or err1 is not None:
                        b_bare += 1
                        all_bare_name.append({
                            "bucket": bname, "country": cname, "wave": wname,
                            "file": rel, "line": lineno, "name": name,
                            "df_from_orgfile_shape": (r1, c1),
                            "all_dfs_shape": (r2, c2),
                            "error": err1,
                        })
                    elif _is_all_null_frame(df1):
                        b_null += 1
                        all_all_null.append({
                            "bucket": bname, "country": cname, "wave": wname,
                            "file": rel, "line": lineno, "name": name,
                            "shape": (r1, c1),
                        })

        bucket_stats[bname] = {
            "levels": len(levels),
            "files": files_count,
            "declared_tables": declared_count,
            "all_dfs_tables": all_dfs_count,
            "tblnames": tblname_count,
            "within_file_duplicates": b_dups,
            "zero_row_tables": b_zero,
            "bare_name_blocks": b_bare,
            "all_null_tables": b_null,
            "files_with_unnamed_tables": b_unnamed_files,
            "unnamed_tables": b_unnamed_tables,
        }

    # Exercise Country.categorical_mapping and Wave.categorical_mapping across all registered countries
    country_errors: list[dict[str, Any]] = []
    wave_errors: list[dict[str, Any]] = []
    country_warnings: list[dict[str, Any]] = []
    wave_warnings: list[dict[str, Any]] = []
    country_empty_tables: list[dict[str, Any]] = []
    wave_empty_tables: list[dict[str, Any]] = []
    total_waves = 0

    for cname in reg_countries:
        c = ll.Country(cname, preload_panel_ids=False)
        try:
            with warnings.catch_warnings(record=True) as wrec:
                warnings.simplefilter("always")
                cm = c.categorical_mapping
            for w in wrec:
                country_warnings.append({
                    "country": cname, "category": w.category.__name__, "message": str(w.message),
                })
            for tname, df in cm.items():
                if df.shape[0] == 0:
                    country_empty_tables.append({"country": cname, "table": tname, "shape": df.shape})
        except Exception as exc:
            country_errors.append({"country": cname, "error": f"{type(exc).__name__}: {exc}"})

        for wname in c.waves:
            total_waves += 1
            try:
                with warnings.catch_warnings(record=True) as wrec:
                    warnings.simplefilter("always")
                    wcm = c[wname].categorical_mapping
                for w in wrec:
                    wave_warnings.append({
                        "country": cname, "wave": wname,
                        "category": w.category.__name__, "message": str(w.message),
                    })
                for tname, df in wcm.items():
                    if df.shape[0] == 0:
                        wave_empty_tables.append({
                            "country": cname, "wave": wname, "table": tname, "shape": df.shape,
                        })
            except Exception as exc:
                wave_errors.append({
                    "country": cname, "wave": wname, "error": f"{type(exc).__name__}: {exc}",
                })

    # Scan non-cascade country .org files (unit_labels.org, units.org, food_items.org, etc.)
    non_cascade_files: list[dict[str, Any]] = []
    for cname in all_country_dirs:
        cdir = croot / cname
        for p in sorted(cdir.rglob("*.org")):
            if p.name in _DOC_ORG_FILENAMES:
                continue
            if p.name == lt.CATEGORICAL_MAPPING_FILE or p.parent.name == lt.CATEGORICAL_MAPPING_DIR:
                continue
            if "Documentation" in p.relative_to(croot).parts:
                continue
            rel_c = p.relative_to(croot).as_posix()
            enc = _NON_UTF8_NON_CASCADE_ENCODINGS.get(rel_c, "utf-8")
            struct = _scan_org_structure(p, encoding=enc)
            zero_rows = []
            for lineno, name, in_blk in struct["declared"]:
                try:
                    with warnings.catch_warnings(record=True):
                        warnings.simplefilter("always")
                        df = lt.df_from_orgfile(p, name=name, encoding=enc)
                    if df.shape[0] == 0:
                        zero_rows.append({"line": lineno, "name": name, "shape": df.shape, "in_block": in_blk})
                except IndexError:
                    zero_rows.append({"line": lineno, "name": name, "shape": (0, 0), "in_block": in_blk})
            non_cascade_files.append({
                "file": rel_c,
                "country": cname,
                "encoding": enc,
                "declared_names": len(struct["declared"]),
                "tblnames": len(struct["tblnames"]),
                "duplicates": len(struct["duplicates"]),
                "non_table_or_empty_names": zero_rows,
            })

    totals = {
        k: sum(bucket_stats[b][k] for b in bucket_stats)
        for k in (
            "levels", "files", "declared_tables", "all_dfs_tables",
            "tblnames", "within_file_duplicates", "zero_row_tables",
            "bare_name_blocks", "all_null_tables",
            "files_with_unnamed_tables", "unnamed_tables",
        )
    }

    return {
        "corpus": {
            "registered_countries": len(reg_countries),
            "isa8_countries": len(isa_reg),
            "non_isa_registered_countries": len(non_isa_reg),
            "unregistered_country_dirs": len(unregistered),
            "total_country_dirs": len(all_country_dirs),
            "declared_waves_exercised": total_waves,
        },
        "buckets": bucket_stats,
        "totals": totals,
        "zero_row_tables": all_zero_row,
        "bare_name_blocks": all_bare_name,
        "all_null_tables": all_all_null,
        "within_file_duplicates": all_duplicates,
        "tblnames": all_tblnames,
        "unnamed_tables": all_unnamed_tables,
        "resolver_exercise": {
            "countries_checked": len(reg_countries),
            "waves_checked": total_waves,
            "country_errors": country_errors,
            "wave_errors": wave_errors,
            "country_warnings": country_warnings,
            "wave_warnings": wave_warnings,
            "country_empty_tables": country_empty_tables,
            "wave_empty_tables": wave_empty_tables,
        },
        "non_cascade_org_files": non_cascade_files,
    }


# ---------------------------------------------------------------------------
# Part B -- Python AST + YAML Mappings + Multi-Level Shadows (GH #1079)
# ---------------------------------------------------------------------------


def _ast_const(node: ast.AST, env: dict[str, Any] | None = None) -> Any:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name) and env and node.id in env:
        return env[node.id]
    if isinstance(node, ast.List):
        # A list of computed paths is still known to be a list, e.g. for
        # "dirs is None". _check_site requires every path to be a string.
        return [_ast_const(e, env) for e in node.elts]
    if isinstance(node, ast.Tuple):
        vals = [_ast_const(e, env) for e in node.elts]
        if all(v is not _UNRESOLVED for v in vals):
            return tuple(vals)
    if isinstance(node, ast.Dict):
        # Dictionary unpacking is common in wrappers, e.g. {label: label, **columns}.
        result = {}
        for key, value in zip(node.keys, node.values):
            v = _ast_const(value, env)
            if key is None:
                if not isinstance(v, dict):
                    return _UNRESOLVED
                result.update(v)
            else:
                k = _ast_const(key, env)
                if not isinstance(k, (str, int, float, tuple)):
                    return _UNRESOLVED
                result[k] = v
        return result
    if isinstance(node, ast.IfExp) and isinstance(node.test, ast.Compare):
        # A wrapper may supply extra keyword arguments only when dirs is set.
        test = node.test
        if len(test.ops) == 1 and isinstance(test.ops[0], (ast.Is, ast.IsNot)):
            obj = _ast_const(test.left, env)
            if obj is not _UNRESOLVED and _ast_const(test.comparators[0], env) is None:
                matches = (obj is None) == isinstance(test.ops[0], ast.Is)
                return _ast_const(node.body if matches else node.orelse, env)
    return _UNRESOLVED


def _extract_idxvar_source_cols(node: ast.AST | None, env: dict[str, Any]) -> list[str] | None:
    """Extract source column name(s) referenced by an ``idxvars`` argument AST.

    Handles string literals (``'Code'``), simple dict specs (``{'_k': 'Code_9b'}``),
    and ``df_data_grabber`` tuple specs (``{'Code': ('Code_9b', format_id)}``).
    Returns ``None`` if dynamically computed (e.g., parameter ``wave``).
    """
    if node is None:
        return ["Code"]
    val = _ast_const(node, env)
    if isinstance(val, str):
        return [val]
    if isinstance(node, ast.Dict):
        cols: list[str] = []
        for v in node.values:
            cv = _ast_const(v, env)
            if isinstance(cv, str):
                cols.append(cv)
            elif isinstance(v, ast.Tuple) and v.elts:
                c0 = _ast_const(v.elts[0], env)
                if isinstance(c0, str):
                    cols.append(c0)
                else:
                    return None
            else:
                return None
        return cols if cols else None
    return None


def _call_name(call_node: ast.Call) -> str | None:
    fn = call_node.func
    if isinstance(fn, ast.Name):
        return fn.id
    if isinstance(fn, ast.Attribute):
        return fn.attr
    return None


def _python_files(pkg_root: Path) -> list[Path]:
    """Use the installed framework with the active configuration tree."""
    framework = {
        p for p in pkg_root.rglob("*.py")
        if not p.is_relative_to(pkg_root / "countries")
        and p != pkg_root / "_categorical_cascade_corpus_audit.py"
    }
    return sorted(framework.union(countries_root().resolve().rglob("*.py")))


def _classify_py_path(path: Path) -> tuple[str, str | None, str | None, str]:
    rel = Path(_source_id(path))
    parts = rel.parts
    if parts[0] == "countries" and len(parts) >= 2:
        country = parts[1]
        bucket = "isa8" if country in _ISA_SET else "non_isa"
        wave = parts[2] if len(parts) >= 4 and parts[2] != "_" else None
        return bucket, country, wave, rel.as_posix()
    return "framework", None, None, rel.as_posix()


def _infer_search_dirs(country: str, wave: str | None, rel_file: str) -> list[str]:
    """Infer cascade search ``dirs`` for a country/wave script location."""
    croot = countries_root().resolve()
    dirs: list[str] = []
    if wave is not None:
        dirs.append(str(croot / country / wave / "_") + "/")
    elif rel_file == "countries/Tanzania/_/_upd_district.py":
        # Runs cwd-relative from Tanzania/2008-15/_/; docstring names 2008-15/_/categorical_mapping.org
        dirs.append(str(croot / "Tanzania" / "2008-15" / "_") + "/")
    dirs.append(str(croot / country / "_") + "/")
    return dirs


def _declaration_frame(path: Path, name: str) -> pd.DataFrame:
    """Mirror _raise_if_declared_empty for a bare name or header at EOF."""
    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")
        try:
            return lt.df_from_orgfile(path, name=name, encoding="utf-8")
        except IndexError:
            return pd.DataFrame()


def _value_aliases(key: str, values: list[str]) -> dict[str, str]:
    # Replay source columns under distinct names. Reusing the key as an
    # output name loses that column when df_data_grabber sets the index.
    aliases = {}
    for i, column in enumerate(values):
        alias = f"_audit_value_{i}"
        aliases[alias + "_" if alias == key else alias] = column
    return aliases


def _check_request_against_rungs(
    *,
    tablename: str,
    fn_arg: str | None,
    key_cols: list[str] | None,
    val_cols: list[str] | None,
    dirs: list[str],
    func_name: str,
    options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Check the first declaration, then replay the complete source-column request.

    A later table that provides the missing value but lacks the key cannot
    establish a fallback. Require the actual resolver to return data too.
    """
    kwargs = dict(options or {})
    result = {
        "status": "unresolved_arguments",
        "unresolved_options": sorted(k for k, v in kwargs.items() if v is _UNRESOLVED),
        "first_declaration": None,
        "selected_level": None,
        "declaring_rung_count": 0,
        "missing_value_cols": [],
        "missing_key_cols": [],
        "silent_value_fallthrough": False,
        "silent_key_fallthrough": False,
        "replayed_ok": False,
        "replay_error": None,
        "replay_error_type": None,
    }
    if (not isinstance(fn_arg, str) or Path(fn_arg).suffix.lower() != ".org"
            or Path(fn_arg).is_absolute() or ".." in Path(fn_arg).parts):
        return result
    levels = fn_arg == lt.CATEGORICAL_MAPPING_FILE
    rungs = lt._categorical_rungs(dirs) if levels else list(dirs)
    declaring = []
    for rung in rungs:
        if levels:
            path = lt.categorical_level_table_file(rung, tablename)
        else:
            candidate = Path(rung) / fn_arg
            path = candidate if candidate.is_file() and lt._org_declares_table(candidate, tablename) else None
        if path is not None:
            declaring.append(path)

    if not declaring:
        return {**result, "status": "absent_everywhere"}
    # Count declarations by name. A lower table's rows may never be read.
    first = declaring[0]
    frame = _declaration_frame(first, tablename)
    result["first_declaration"] = _source_id(first)
    result["declaring_rung_count"] = len(declaring)
    missing_val = [v for v in val_cols or [] if v not in frame]
    missing_key = [k for k in key_cols or [] if k not in frame]
    result["missing_value_cols"] = missing_val
    result["missing_key_cols"] = missing_key
    if result["unresolved_options"] or not val_cols or not key_cols or len(key_cols) != 1:
        return result

    try:
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            if func_name == "code_label_map":
                mapping = lt.code_label_map(
                    tablename, dirs, value=val_cols[0], idxvars=key_cols[0], fn=fn_arg, **kwargs
                )
            else:
                resolver = (lt._get_packaged_categorical_mapping
                            if func_name == "_get_packaged_categorical_mapping"
                            else lt.get_categorical_mapping)
                mapping = resolver(
                    fn=fn_arg, tablename=tablename, idxvars=key_cols[0], dirs=dirs,
                    **kwargs, **_value_aliases(key_cols[0], val_cols),
                )
        result["replayed_ok"] = len(mapping) > 0
    except lt.CategoricalMappingConflictError:
        raise
    except Exception as exc:
        result["replay_error_type"] = type(exc).__name__
        result["replay_error"] = f"{type(exc).__name__}: {exc}"

    if frame.empty:
        result["status"] = "declared_empty"
    elif missing_val or missing_key:
        result["status"] = "missing_column"
    else:
        result["status"] = "resolved" if result["replayed_ok"] else "replay_failed"
    if not result["replayed_ok"]:
        return result
    if not (missing_val or missing_key) or kwargs.get("missing_ok"):
        # A permissive read fills missing columns at the first declaration.
        result["selected_level"] = _source_id(first)
        return result

    required = set(key_cols + val_cols)
    for path in declaring[1:]:
        lower = _declaration_frame(path, tablename)
        if lower.empty:
            break  # GH #1036 refuses an empty declaration.
        if required.issubset(lower.columns):
            result["selected_level"] = _source_id(path)
            result["silent_value_fallthrough"] = bool(missing_val)
            result["silent_key_fallthrough"] = bool(missing_key)
            break
    return result


def _assignments(statements, env, before):
    """Bind only simple assignments completed before the expression."""
    for stmt in statements:
        if (stmt.end_lineno, stmt.end_col_offset) > (before.lineno, before.col_offset):
            break
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            env[stmt.targets[0].id] = _ast_const(stmt.value, env)
    return env


def _arguments(node, names, env):
    """Bind positional, named and literal **keywords, retaining unknowns."""
    args = {key: _ast_const(expr, env) for key, expr in zip(names, node.args)}
    for kw in node.keywords:
        val = _ast_const(kw.value, env)
        if kw.arg is None and isinstance(val, dict):
            args.update(val)
        else:
            args[kw.arg] = val  # None marks an unresolved **expression.
    return args


def _function_env(func, module_body, before, caller=None, caller_env=None):
    """Defaults bind at definition. Direct callers supply current global values."""
    definition = _assignments(module_body, {}, func)
    env = _assignments(module_body, {}, caller) if caller else definition.copy()
    args = func.args
    positional = [a.arg for a in args.posonlyargs + args.args]
    keys = [a.arg for a in args.kwonlyargs]
    env.update(dict.fromkeys(positional + keys, _UNRESOLVED))
    for name, default in zip(reversed(positional), reversed(args.defaults)):
        env[name] = _ast_const(default, definition)
    for name, default in zip(keys, args.kw_defaults):
        if default is not None:
            env[name] = _ast_const(default, definition)
    supplied = _arguments(caller, positional, caller_env) if caller else {}
    for name in positional + keys:
        if name in supplied:
            env[name] = supplied.pop(name)
        elif None in supplied:
            env[name] = _UNRESOLVED
    if args.kwarg:
        env[args.kwarg.arg] = supplied if None not in supplied else _UNRESOLVED
    return _assignments(func.body, env, before)


_CODE_PARAMS = ("tablename", "dirs", "value", "idxvars", "fn", "dual_keys")
_MAP_PARAMS = ("fn", "tablename", "idxvars", "dirs", "asdict")
_DEFAULT_DIRS = object()


def _source_columns(node, func_name, env):
    """Evaluate the resolver arguments afresh for each bound wrapper call."""
    label_map = func_name == "code_label_map"
    params = _CODE_PARAMS if label_map else _MAP_PARAMS
    args = _arguments(node, params, env)
    fn = args.get("fn", lt.CATEGORICAL_MAPPING_FILE)
    is_dta = not label_map and (
        (len(node.args) == 1 and not node.keywords)
        or (isinstance(fn, str) and fn.lower().endswith(".dta"))
    )
    idx = params.index("idxvars")
    idx_node = node.args[idx] if len(node.args) > idx else next(
        (kw.value for kw in node.keywords if kw.arg == "idxvars"), None
    )
    keys = _extract_idxvar_source_cols(idx_node, env)
    if idx_node is None and "idxvars" in args:
        keys = [args["idxvars"]] if isinstance(args["idxvars"], str) else None

    if label_map:
        values = [args.get("value", "Label")]
        options = {"dual_keys"}
    else:
        options = lt._GRABBER_OPTIONS | {"asdict"}
        values = [val for k, val in args.items() if k not in params and k not in options]
    # A dynamic argument must not be replaced with a convenient default.
    if None in args or not all(isinstance(v, str) for v in values):
        values = None
    supplied_options = {k: args[k] for k in options if k in args}
    return {
        "is_dta": is_dta,
        "tablename": args.get("tablename") if isinstance(args.get("tablename"), str) else None,
        "fn": fn if isinstance(fn, str) else None,
        "key_cols": keys,
        "val_cols": values,
    }, args.get("dirs", _DEFAULT_DIRS), supplied_options


def _check_site(site, dirs_arg, options, path):
    """Anchor literal relative levels at the script, label other path estimates."""
    if isinstance(dirs_arg, (list, tuple)) and all(isinstance(d, str) for d in dirs_arg):
        levels = [(path.parent / d).resolve() for d in dirs_arg]
        # The census never follows script literals into unrelated storage.
        roots = (countries_root().resolve(), lt.global_categorical_level().resolve())
        if any(not (d.is_relative_to(roots[0]) or d == roots[1]) for d in levels):
            raise ValueError(f"Out-of-scope lookup in {site['file']} at {levels!r}")
        dirs = [str(d) for d in levels]
        site["dirs_source"] = "literal"
    else:
        dirs = _infer_search_dirs(site["country"], site["wave"], site["file"])
        site["dirs_source"] = "inferred_default" if dirs_arg is _DEFAULT_DIRS else "inferred_dynamic"
    site["dirs"] = [_source_id(Path(d)) for d in dirs]
    site["check"] = _check_request_against_rungs(
        tablename=site["tablename"], fn_arg=site["fn"],
        key_cols=site["key_cols"], val_cols=site["val_cols"],
        dirs=dirs, func_name=site["func"], options=options,
    )


def _enclosing_function(node, parents):
    owner = parents.get(node)
    while owner is not None and not isinstance(owner, ast.FunctionDef):
        owner = parents.get(owner)
    return owner


def _direct_callers(tree, calls, parents, wrapper, node, fname):
    """Bind one named caller. Re-evaluate local dictionaries and **kwargs too."""
    if isinstance(parents.get(wrapper), ast.ClassDef):
        return  # Method dispatch requires object identity.
    scope = _enclosing_function(wrapper, parents)
    for caller in calls:
        if not isinstance(caller.func, ast.Name) or caller.func.id != wrapper.name:
            continue
        owner = _enclosing_function(caller, parents)
        if owner is wrapper or (scope is not None and owner is not scope):
            continue
        if owner is None and caller.lineno <= wrapper.lineno:
            continue
        if owner is None:
            caller_env = _assignments(tree.body, {}, caller)
        else:
            caller_env = _function_env(owner, tree.body, caller)
        bound = _function_env(wrapper, tree.body, node, caller, caller_env)
        yield caller, owner, _source_columns(node, fname, bound)


def audit_cascade_call_sites() -> dict[str, Any]:
    """Count framework and active country sources. Replay statically bound requests.

    Follow simple assignments in source order and expand one named in-file
    caller. Syntactic defaults and inferred paths describe candidate requests.
    No control flow, object dispatch or additional caller is evaluated.
    """
    py_files = _python_files(_pkg_root())
    by_func: Counter[str] = Counter()
    by_bucket_func: Counter[tuple[str, str]] = Counter()
    cascade_sites = []
    expanded_wrapper_requests = []
    unexpanded_sites = []
    unknown_callers = []

    for p in py_files:
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        bucket, country, wave, rel = _classify_py_path(p)
        parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
        calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]

        for node in calls:
            fname = _call_name(node)
            if fname not in AST_TARGET_CALLABLES:
                continue
            mod_env = _assignments(tree.body, {}, node)
            if fname == "df_data_grabber" and not any(kw.arg == "orgtbl" for kw in node.keywords):
                a0 = _ast_const(node.args[0], mod_env) if node.args else _UNRESOLVED
                if not (isinstance(a0, str) and a0.endswith(".org")):
                    continue
            by_func[fname] += 1
            by_bucket_func[(bucket, fname)] += 1
            if fname not in _CASCADE_CALLABLES:
                continue

            enc = _enclosing_function(node, parents)
            env = _function_env(enc, tree.body, node) if enc else mod_env
            columns, dirs_arg, options = _source_columns(node, fname, env)
            origin = {"bucket": bucket, "country": country, "wave": wave, "file": rel, "func": fname}
            site = {**origin, **columns, "line": node.lineno,
                    "enclosing": enc.name if enc else None, "check": None}
            cascade_sites.append(site)
            if columns["is_dta"] or country is None:
                continue
            variants = list(_direct_callers(tree, calls, parents, enc, node, fname)) if enc else []
            # Count a static site once if all its callers agree. Keep the
            # caller bindings even when they differ from declared defaults.
            if columns["tablename"] is not None and not variants:
                _check_site(site, dirs_arg, options, p)
                continue
            if columns["tablename"] is not None and variants:
                common = variants[0][2]
                request, paths, opts = common
                if (request["tablename"] is not None and not request["is_dta"]
                        and all(args == common for _, _, args in variants)):
                    site.update(request, caller_lines=[c.lineno for c, _, _ in variants])
                    _check_site(site, paths, opts, p)
                    continue
            expanded = False
            for caller, owner, (request, paths, opts) in variants:
                if request["is_dta"]:
                    continue
                record = {**origin, **request, "wrapper": enc.name,
                          "wrapper_line": node.lineno, "caller_line": caller.lineno,
                          "caller_function": owner.name if owner else None}
                if request["tablename"] is None:
                    unknown_callers.append(record)
                    continue
                _check_site(record, paths, opts, p)
                expanded_wrapper_requests.append(record)
                expanded = True
            if not expanded:
                unexpanded_sites.append(site)

    org_sites = [s for s in cascade_sites if not s["is_dta"]]
    dta_sites = [s for s in cascade_sites if s["is_dta"]]
    static_org_sites = [s for s in org_sites if s["tablename"] is not None]
    dynamic_org_sites = [s for s in org_sites if s["tablename"] is None]
    # An expanded wrapper request can be just as absent as a direct one.
    checked = [s for s in static_org_sites if s["check"] is not None]
    requests = checked + expanded_wrapper_requests
    falls = [r for r in requests if r["check"]["silent_value_fallthrough"]
             or r["check"]["silent_key_fallthrough"]]
    explicit = [r for r in falls if r["dirs_source"] == "literal"]

    return {
        "python_files_scanned": len(py_files),
        "total_target_call_sites": sum(by_func.values()),
        "by_func": dict(sorted(by_func.items())),
        "by_bucket_func": {f"{b}:{f}": n for (b, f), n in sorted(by_bucket_func.items())},
        "cascade_call_sites": {
            "total": len(cascade_sites),
            "dta_calls": len(dta_sites),
            "org_calls": len(org_sites),
            "static_org_calls": len(static_org_sites),
            "dynamic_wrapper_org_calls": len(dynamic_org_sites),
            "country_static_replayed": sum(s["check"]["replayed_ok"] for s in checked),
            "country_static_checked": len(checked),
            "wrapper_expanded_requests": len(expanded_wrapper_requests),
            "wrapper_expanded_replayed": sum(
                1 for r in expanded_wrapper_requests if r["check"]["replayed_ok"]
            ),
        },
        "live_value_fallthroughs": [r for r in explicit if r["check"]["silent_value_fallthrough"]],
        "live_key_fallthroughs": [r for r in explicit if r["check"]["silent_key_fallthrough"]],
        "inferred_fallthroughs": [r for r in falls if r["dirs_source"] != "literal"],
        "missing_column_sites": [r for r in requests if r["check"]["status"] == "missing_column"],
        "absent_everywhere_sites": [r for r in requests if r["check"]["status"] == "absent_everywhere"],
        "checked_requests": requests,
        "framework_org_sites": [s for s in org_sites if s["country"] is None],
        "unexpanded_sites": unexpanded_sites,
        "unknown_wrapper_callers": unknown_callers,
        "dirs_sources": dict(Counter(r["dirs_source"] for r in requests)),
        "unreplayed_requests": [r for r in requests if not r["check"]["replayed_ok"]],
    }


def audit_yaml_mappings() -> dict[str, Any]:
    """Count physical YAML references, then check each configured logical visit."""
    croot = countries_root().resolve()
    yaml_errors: list[dict[str, Any]] = []
    total_entries = 0
    cat_refs: list[dict[str, Any]] = []
    issues: list[dict[str, Any]] = []
    country_cache: dict[str, ll.Country] = {}

    for yml_path in sorted(croot.rglob("*.yml")):
        if yml_path.name not in {"data_info.yml", "data_scheme.yml"}:
            continue
        rel = yml_path.relative_to(croot)
        cname = rel.parts[0]
        folder = rel.parts[1] if len(rel.parts) >= 3 and rel.parts[1] != "_" else None
        try:
            with open(yml_path, "r", encoding="utf-8") as fh:
                data = cmod.load_yaml(fh)
        except Exception as exc:
            yaml_errors.append({"file": rel.as_posix(), "error": str(exc)})
            continue

        def _walk(obj: Any, path_keys: list[str]) -> None:
            nonlocal total_entries
            if isinstance(obj, dict):
                for k, v in obj.items():
                    if k in ("mapping", "mappings"):
                        total_entries += 1
                        if isinstance(v, list):
                            specs = (
                                [v]
                                if all(not isinstance(x, list) for x in v) and len(v) >= 3
                                else [item for item in v if isinstance(item, list) and len(item) >= 3]
                            )
                            for spec in specs:
                                cat_refs.append({
                                    "bucket": "isa8" if cname in _ISA_SET else "non_isa",
                                    "country": cname,
                                    "wave_folder": folder,
                                    "file": rel.as_posix(),
                                    "keypath": ".".join(path_keys + [k]),
                                    "table": spec[0],
                                    "key_col": spec[1],
                                    "val_col": spec[2],
                                })
                    _walk(v, path_keys + [str(k)])
            elif isinstance(obj, list):
                for idx, item in enumerate(obj):
                    _walk(item, path_keys + [str(idx)])

        _walk(data, [])

    checks = []
    orphaned_wave_refs = []
    for ref in cat_refs:
        cname = ref["country"]
        if cname not in country_cache:
            country_cache[cname] = ll.Country(cname, preload_panel_ids=False)
        c = country_cache[cname]
        folder = ref["wave_folder"]
        visits = [None] if folder is None else sorted(cmod._logical_folder_visits(c, folder))
        if not visits:
            orphaned_wave_refs.append(ref)
        for visit in visits:
            check = {**ref, "wave": visit}
            checks.append(check)
            tables = c.categorical_mapping if visit is None else c[visit].categorical_mapping
            if ref["table"] not in tables:
                issues.append({"kind": "missing_table", **check})
                continue
            df = tables[ref["table"]]
            if df.empty or ref["key_col"] not in df or ref["val_col"] not in df:
                issues.append({
                    "kind": "missing_column_or_empty",
                    "columns": list(df.columns),
                    "shape": df.shape,
                    **check,
                })

    return {
        "yaml_parse_errors": yaml_errors,
        "total_mapping_entries": total_entries,
        "categorical_table_refs": len(cat_refs),
        "resolved_scopes": checks,
        "orphaned_wave_refs": orphaned_wave_refs,
        "isa8_refs": sum(1 for r in cat_refs if r["bucket"] == "isa8"),
        "non_isa_refs": sum(1 for r in cat_refs if r["bucket"] == "non_isa"),
        "by_table": dict(sorted(Counter(r["table"] for r in cat_refs).items())),
        "issues": issues,
    }


def audit_multi_level_shadows() -> dict[str, Any]:
    """Enumerate every multi-level table shadow and latent #1079 column-gap surface."""
    croot = countries_root().resolve()
    global_tables = lt.load_categorical_level(lt.global_categorical_level())
    shadows: list[dict[str, Any]] = []

    for cname in sorted(ll.countries()):
        c = ll.Country(cname, preload_panel_ids=False)
        bucket = "isa8" if cname in _ISA_SET else "non_isa"
        cdir = croot / cname / "_"
        ctables = lt.load_categorical_level(cdir) if cdir.is_dir() else {}

        for tname, cdf in sorted(ctables.items()):
            for gk, gdf in global_tables.items():
                if gk.lower() == tname.lower():
                    miss = sorted(set(gdf.columns) - set(cdf.columns))
                    shadows.append({
                        "kind": "country->global",
                        "bucket": bucket,
                        "country": cname,
                        "wave_folder": None,
                        "table": tname,
                        "lower_table": gk,
                        "upper_columns": list(cdf.columns),
                        "lower_columns": list(gdf.columns),
                        "upper_key": cmod._categorical_key_column(cdf),
                        "lower_key": cmod._categorical_key_column(gdf),
                        "missing_in_upper": miss,
                    })

        seen_wf: set[str] = set()
        for w in c.waves:
            wf = c[w].wave_folder
            if wf in seen_wf:
                continue
            seen_wf.add(wf)
            wdir = c[w].file_path / "_"
            wtables = lt.load_categorical_level(wdir) if wdir.is_dir() else {}
            for tname, wdf in sorted(wtables.items()):
                for ck, cdf in ctables.items():
                    if ck.lower() == tname.lower():
                        miss = sorted(set(cdf.columns) - set(wdf.columns))
                        shadows.append({
                            "kind": "wave->country",
                            "bucket": bucket,
                            "country": cname,
                            "wave_folder": wf,
                            "table": tname,
                            "lower_table": ck,
                            "upper_columns": list(wdf.columns),
                            "lower_columns": list(cdf.columns),
                            "upper_key": cmod._categorical_key_column(wdf),
                            "lower_key": cmod._categorical_key_column(cdf),
                            "missing_in_upper": miss,
                        })
                for gk, gdf in global_tables.items():
                    if gk.lower() == tname.lower():
                        miss = sorted(set(gdf.columns) - set(wdf.columns))
                        shadows.append({
                            "kind": "wave->global",
                            "bucket": bucket,
                            "country": cname,
                            "wave_folder": wf,
                            "table": tname,
                            "lower_table": gk,
                            "upper_columns": list(wdf.columns),
                            "lower_columns": list(gdf.columns),
                            "upper_key": cmod._categorical_key_column(wdf),
                            "lower_key": cmod._categorical_key_column(gdf),
                            "missing_in_upper": miss,
                        })

    latent_gaps = [s for s in shadows if s["missing_in_upper"]]
    return {
        "total_shadows": len(shadows),
        "latent_column_gap_count": len(latent_gaps),
        "shadows": shadows,
        "latent_column_gaps": latent_gaps,
    }


# ---------------------------------------------------------------------------
# Part C -- Cache-Hash Closure Probe & Policy Blast-Radius Prototypes
# ---------------------------------------------------------------------------


def probe_categorical_cache_hash_closures() -> dict[str, Any]:
    """Estimate reachability via build-transform and framework import closures.

    The *_moved fields count eligible keys reached by a callable. A real
    source edit can leave a normalized fingerprint unchanged. The empirical
    controls in the tests measure changes separately.
    """
    root_qnames: dict[str, tuple[set[str], tuple[Any, ...]]] = {}
    bt_roots_by_target: dict[str, list[str]] = defaultdict(list)

    for name, (fn, _tables) in sorted(br._BUILD_TRANSFORMS.items()):
        parts = br._closure_parts(fn, set())
        assert len(parts) > 0, f"empty closure for {name}"
        qnames = {p.split("=", 1)[0] for p in parts}
        root_qnames[name] = (qnames, _tables)
        for target in CACHE_PROBE_CALLABLES:
            if target in qnames:
                bt_roots_by_target[target].append(name)

    bt_by_table_cache: dict[str, set[str]] = {}

    def _btf_qnames(tbl: str) -> set[str]:
        if tbl not in bt_by_table_cache:
            acc: set[str] = set()
            for _rname, (qnames, rtables) in root_qnames.items():
                if not rtables or tbl in rtables:
                    acc |= qnames
            bt_by_table_cache[tbl] = acc
        return bt_by_table_cache[tbl]

    fn_qnames_cache: dict[Any, set[str]] = {}

    def _fn_qnames(obj: Any) -> set[str]:
        if obj not in fn_qnames_cache:
            fn_qnames_cache[obj] = {
                p.split("=", 1)[0] for p in br._closure_parts(obj, set())
            }
        return fn_qnames_cache[obj]

    def _pys_qnames(py_paths: tuple[str, ...]) -> set[str]:
        acc: set[str] = set()
        for path in py_paths:
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    tree = ast.parse(fh.read())
            except (OSError, SyntaxError, UnicodeDecodeError, ValueError):
                continue
            targets: list[tuple[str, str]] = []
            aliases: dict[str, str] = {}
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("lsms_library"):
                    for a in node.names:
                        targets.append((node.module, a.name))
                elif isinstance(node, ast.Import):
                    for a in node.names:
                        if a.name.startswith("lsms_library"):
                            aliases[a.asname or a.name] = a.name
            if aliases:
                for node in ast.walk(tree):
                    if (
                        isinstance(node, ast.Attribute)
                        and isinstance(node.value, ast.Name)
                        and node.value.id in aliases
                    ):
                        targets.append((aliases[node.value.id], node.attr))
            for modname, attr in sorted(set(targets)):
                try:
                    obj = getattr(importlib.import_module(modname), attr, None)
                except Exception:
                    obj = None
                if br._is_build_callable(obj):
                    acc |= _fn_qnames(obj)
        return acc

    reg_countries = sorted(ll.countries())
    country_py_hits: dict[str, set[str]] = defaultdict(set)
    wave_py_hits: dict[str, set[tuple[str, str]]] = defaultdict(set)
    country_table_total_hits: Counter[str] = Counter()
    wave_table_total_hits: Counter[str] = Counter()
    country_table_fw_only: Counter[str] = Counter()
    wave_table_fw_only: Counter[str] = Counter()
    countries_fw_only: dict[str, set[str]] = defaultdict(set)

    total_country_tables = 0
    total_wave_tables = 0
    eligible_wave_tables = 0
    unhashable_waves = []

    for cname in reg_countries:
        c = ll.Country(cname, preload_panel_ids=False)
        cdir = c.file_path / "_"
        cpys = tuple(sorted(str(p) for p in cdir.glob("*.py"))) if cdir.is_dir() else ()
        cq = _pys_qnames(cpys)
        for target in CACHE_PROBE_CALLABLES:
            if target in cq:
                country_py_hits[target].add(cname)

        wave_q: dict[str, set[str]] = {}
        for w in c.waves:
            wdir = c[w].file_path / "_"
            if not wdir.is_dir():
                # Wave._input_hash returns None before either closure is folded in.
                unhashable_waves.append((cname, w))
                continue
            wpys = tuple(sorted(str(p) for p in wdir.glob("*.py")))
            wq = _pys_qnames(wpys)
            wave_q[w] = wq
            for target in CACHE_PROBE_CALLABLES:
                if target in wq:
                    wave_py_hits[target].add((cname, w))

        union_fw = set(cq)
        for qnames in wave_q.values():
            union_fw |= qnames

        for tbl in c.data_scheme:
            total_country_tables += 1
            bt_tbl = _btf_qnames(tbl)
            total_wave_tables += len(c.waves)
            eligible_wave_tables += len(wave_q)
            for qnames in wave_q.values():
                w_fw = cq | qnames
                w_eff = bt_tbl | w_fw
                for target in CACHE_PROBE_CALLABLES:
                    if target in w_eff:
                        wave_table_total_hits[target] += 1
                    if target in w_fw and target not in bt_tbl:
                        wave_table_fw_only[target] += 1
            c_eff = bt_tbl | union_fw
            for target in CACHE_PROBE_CALLABLES:
                if target in c_eff:
                    country_table_total_hits[target] += 1
                if target in union_fw and target not in bt_tbl:
                    country_table_fw_only[target] += 1
                    countries_fw_only[target].add(cname)

    per_callable: dict[str, dict[str, Any]] = {}
    for target in CACHE_PROBE_CALLABLES:
        roots = bt_roots_by_target.get(target, [])
        per_callable[target] = {
            "in_build_transforms": bool(roots),
            "build_transform_roots": roots,
            "country_py_dirs": len(country_py_hits[target]),
            "wave_py_dirs": len(wave_py_hits[target]),
            "country_tables_moved": country_table_total_hits[target],
            "wave_tables_moved": wave_table_total_hits[target],
            "country_tables_fw_only": country_table_fw_only[target],
            "wave_tables_fw_only": wave_table_fw_only[target],
            "countries_fw_only": sorted(countries_fw_only[target]),
        }

    return {
        "registered_countries": len(reg_countries),
        "total_country_tables": total_country_tables,
        "total_wave_tables": total_wave_tables,
        "eligible_wave_tables": eligible_wave_tables,
        "unhashable_waves": unhashable_waves,
        "measurement": "static_closure_reachability",
        "callables": per_callable,
    }


# ---------------------------------------------------------------------------
# Part C -- Pure Read-Only Policy Prototypes (Option A refusal vs Option B warning)
# ---------------------------------------------------------------------------


def simulate_empty_table_policy(
    level: Path,
    *,
    global_maps: dict[str, pd.DataFrame] | None = None,
    policy: str = "option_a",
) -> dict[str, pd.DataFrame]:
    """Simulate read-time ``load_categorical_level`` + ``_merge_categorical_tables``
    handling of declared empty / all-null / bare-header tables (GH #1080).

    Policies:
    - ``'baseline'``: current behaviour -- loads empty tables and passes them into
      ``_merge_categorical_tables`` (silently wiping non-additive global tables, and
      silently wiping additive global tables when the local table has no columns).
    - ``'option_a'``: refuse at level load by raising
      :class:`~lsms_library.local_tools.EmptyCategoricalTableError` for any declared
      zero-row, bare ``#+name:``, or all-null/separator-only table.
    - ``'option_b'``: emit :class:`CategoricalMappingWarning` and skip the empty
      table so the lower-level table is preserved rather than silently overwritten.
    """
    if policy not in ("baseline", "option_a", "option_b"):
        raise ValueError(f"Unknown policy {policy!r}")

    loaded = lt.load_categorical_level(level)
    base = dict(global_maps or {})

    if policy == "baseline":
        return cmod._merge_categorical_tables(base, loaded)

    filtered: dict[str, pd.DataFrame] = {}
    for name, df in loaded.items():
        is_empty = df.shape[0] == 0 or df.shape[1] == 0 or _is_all_null_frame(df)
        if not is_empty:
            filtered[name] = df
            continue
        reason = (
            "no columns (bare #+name:)"
            if df.shape[1] == 0
            else "zero data rows"
            if df.shape[0] == 0
            else "all-null / separator-only rows"
        )
        if policy == "option_a":
            raise lt.EmptyCategoricalTableError(
                f"Read-time categorical table {name!r} at level {level} has {reason} "
                f"(GH #1080 Option A refusal)."
            )
        warnings.warn(
            f"Read-time categorical table {name!r} at level {level} has {reason}; "
            f"skipping empty override so lower level is preserved (GH #1080 Option B).",
            CategoricalMappingWarning,
            stacklevel=2,
        )
    return cmod._merge_categorical_tables(base, filtered)


def simulate_missing_column_policy(
    *,
    tablename: str,
    dirs: list[str],
    idxvars: str = "Code",
    value_col: str = "Label",
    fn: str = lt.CATEGORICAL_MAPPING_FILE,
    policy: str = "option_a",
) -> dict[Any, Any]:
    """Simulate cascade resolution when a higher-priority rung declares a NON-EMPTY
    ``tablename`` that lacks the requested key or value column (GH #1079).

    Policies:
    - ``'baseline'``: current ``get_categorical_mapping`` behaviour -- raises
      ``KeyError`` inside ``df_data_grabber`` and silently falls through to the next
      rung.
    - ``'option_a'``: refuse with :class:`MissingCategoricalColumnError` naming the
      declaring file, level, missing column(s), available columns, and the lower rung
      that would have been served silently.
    - ``'option_b'``: warn about missing columns and any verified lower match,
      then continue the cascade.
    """
    if policy not in ("baseline", "option_a", "option_b"):
        raise ValueError(f"Unknown policy {policy!r}")

    if policy == "baseline":
        res = lt.get_categorical_mapping(
            fn=fn, tablename=tablename, idxvars=idxvars, dirs=dirs,
            **_value_aliases(idxvars, [value_col]),
        )
        return dict(res) if isinstance(res, dict) else res.to_dict()

    levels = fn == lt.CATEGORICAL_MAPPING_FILE
    rungs = lt._categorical_rungs(dirs) if levels else list(dirs)

    last_exc: Exception = FileNotFoundError(f"no rungs to search: {dirs}")
    for k, d in enumerate(rungs):
        if levels:
            path = lt.categorical_level_table_file(d, tablename)
            if path is None:
                last_exc = KeyError(f"No table {tablename} at level {d}.")
                continue
        else:
            cand = Path(d) / fn
            if not cand.is_file():
                last_exc = FileNotFoundError(str(cand))
                continue
            path = cand

        # Check empty first (preserves GH #1036 contract)
        try:
            df = lt.df_from_orgfile(path, name=tablename, encoding="utf-8")
        except (KeyError, IndexError) as exc:
            lt._raise_if_declared_empty(path, tablename, d, rungs[k + 1:], levels, fn, exc)
            last_exc = exc
            continue
        if df.shape[0] == 0:
            lt._raise_if_declared_empty(
                path, tablename, d, rungs[k + 1:], levels, fn,
                KeyError(f"No table {tablename} in {path}."),
            )

        missing = [c for c in (idxvars, value_col) if c not in df.columns]
        if missing:
            replay = _check_request_against_rungs(
                tablename=tablename, fn_arg=fn, key_cols=[idxvars], val_cols=[value_col],
                dirs=rungs[k:], func_name="get_categorical_mapping",
            )
            lower_hit = replay["selected_level"]
            where_next = (
                f"would silently fall through to {lower_hit}"
                if lower_hit is not None
                else "no lower level served the complete request"
            )
            msg = (
                f"Non-empty categorical table {tablename!r} in {path} (level {d}) "
                f"lacks requested column(s) {missing} (available: {list(df.columns)}); "
                f"{where_next} (GH #1079)."
            )
            if policy == "option_a":
                raise MissingCategoricalColumnError(msg)
            warnings.warn(msg, CategoricalMappingWarning, stacklevel=2)
            last_exc = KeyError(msg)
            continue

        # Present with all required columns -- resolve via sanctioned df_data_grabber
        grabbed = lt.df_data_grabber(
            path, idxvars, orgtbl=tablename, encoding="utf-8", **_value_aliases(idxvars, [value_col])
        )
        return grabbed.squeeze(axis=1).to_dict()

    raise last_exc


def run_full_corpus_audit() -> dict[str, Any]:
    """Run Parts A, B, and C end-to-end and return a structured report dictionary."""
    return {
        "part_a": audit_cascade_org_corpus(),
        "part_b_ast": audit_cascade_call_sites(),
        "part_b_yaml": audit_yaml_mappings(),
        "part_b_shadows": audit_multi_level_shadows(),
        "part_c_cache_probe": probe_categorical_cache_hash_closures(),
    }
