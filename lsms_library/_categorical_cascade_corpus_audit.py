"""Read-only full-corpus categorical cascade census & blast-radius audit (GH #1080, #1079).

This module is intentionally **unimported** by runtime builders (``__init__.py``,
``country.py``, ``local_tools.py``, ``transformations.py``, ``_build_registry.py``,
country modules, and wave scripts) so that auditing the full corpus and simulating
read-time / cascade policy options moves **0** cache hashes and leaves all runtime
behaviour unchanged.

Scope (100% source-free -- inspects packaged Org mapping tables, YAML
``mapping:``/``mappings:`` declarations, Python AST call sites, read-time
``Country``/``Wave`` categorical resolvers, and ``_build_registry`` closures without
reading any DVC microdata blob):

- **Part A (GH #1080)**: Full-corpus census across the cross-country global level,
  all 8 ISA countries, all 30 non-ISA registered countries, and all 11 unregistered
  directories under ``countries_root()`` (plus non-cascade country ``.org`` files
  such as ``unit_labels.org`` / ``units.org``).  Detects zero-row tables, bare
  ``#+name:`` blocks, all-null/separator-only tables, within-file duplicate
  ``#+name:`` declarations, ``#+tblname:`` declarations, and unnamed Org tables,
  and exercises ``Country.categorical_mapping`` / ``Wave.categorical_mapping`` across
  every registered country and declared wave.
- **Part B (GH #1079)**: Full-corpus Python AST scan of every ``.py`` file under
  ``lsms_library/`` plus sanctioned ``country.load_yaml`` scan of every
  ``data_info.yml`` / ``data_scheme.yml``, resolving direct static calls,
  wrapper-expanded calls, YAML ``mapping:``/``mappings:`` list references, and
  every multi-level table shadow (``wave->country``, ``wave->global``,
  ``country->global``) to distinguish live silent column-fallthroughs from latent
  column-gap surfaces.
- **Part C (GH #1080 & #1079)**: Empirical cache-hash closure probe over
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
from dataclasses import dataclass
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
    pkg_root = _pkg_root()
    croot = countries_root().resolve()
    reg_countries = sorted(ll.countries())
    reg_set = set(reg_countries)
    all_country_dirs = sorted(
        p.name for p in croot.iterdir() if p.is_dir() and not p.name.startswith(".")
    )
    non_isa_reg = [c for c in reg_countries if c not in _ISA_SET]
    unregistered = [c for c in all_country_dirs if c not in reg_set]

    buckets_spec: list[tuple[str, list[tuple[str | None, str | None, Path]]]] = [
        ("global", [(None, None, lt.global_categorical_level().resolve())]),
        ("isa8", _enumerate_country_levels(list(ISA_COUNTRIES))),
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
                rel = f.resolve().relative_to(pkg_root).as_posix()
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
            if "Documentation" in p.parts:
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
            "isa8_countries": len(ISA_COUNTRIES),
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
        vals = [_ast_const(e, env) for e in node.elts]
        if all(v is not _UNRESOLVED for v in vals):
            return vals
    if isinstance(node, ast.Tuple):
        vals = [_ast_const(e, env) for e in node.elts]
        if all(v is not _UNRESOLVED for v in vals):
            return tuple(vals)
    if isinstance(node, ast.Dict):
        keys = [_ast_const(k, env) for k in node.keys if k is not None]
        vals = [_ast_const(v, env) for v in node.values]
        if len(keys) == len(node.keys) and all(k is not _UNRESOLVED for k in keys) and all(v is not _UNRESOLVED for v in vals):
            return dict(zip(keys, vals))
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


def _classify_py_path(path: Path, pkg_root: Path) -> tuple[str, str | None, str | None, str]:
    rel = path.resolve().relative_to(pkg_root)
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


def _check_request_against_rungs(
    *,
    tablename: str,
    fn_arg: str,
    key_cols: list[str] | None,
    val_cols: list[str],
    dirs: list[str],
    func_name: str,
) -> dict[str, Any]:
    """Inspect every declaring rung along ``dirs`` (+ global) and replay the real resolver."""
    levels = fn_arg == lt.CATEGORICAL_MAPPING_FILE
    rungs = lt._categorical_rungs(dirs) if levels else list(dirs)

    declaring: list[tuple[str, Path, pd.DataFrame]] = []
    for r in rungs:
        if levels:
            p = lt.categorical_level_table_file(r, tablename)
        else:
            cand = Path(r) / fn_arg
            p = cand if cand.is_file() and lt._org_declares_table(cand, tablename) else None
        if p is not None:
            with warnings.catch_warnings(record=True):
                warnings.simplefilter("always")
                df = lt.df_from_orgfile(p, name=tablename, encoding="utf-8")
            declaring.append((r, p, df))

    if not declaring:
        return {
            "status": "absent_everywhere",
            "selected_level": None,
            "missing_value_cols": [],
            "missing_key_cols": [],
            "silent_value_fallthrough": False,
            "silent_key_fallthrough": False,
            "replayed_ok": False,
        }

    first_r, first_p, first_df = declaring[0]
    first_cols = set(first_df.columns)
    missing_val = [vc for vc in val_cols if vc not in first_cols]
    missing_key = [kc for kc in (key_cols or []) if kc not in first_cols]

    later_val_hit = any(
        all(vc in df.columns for vc in val_cols) for _, _, df in declaring[1:]
    ) if missing_val else False
    later_key_hit = any(
        all(kc in df.columns for kc in (key_cols or [])) for _, _, df in declaring[1:]
    ) if missing_key else False

    replayed_ok = False
    if val_cols and key_cols and len(key_cols) == 1 and not missing_val and not missing_key:
        try:
            with warnings.catch_warnings(record=True):
                warnings.simplefilter("always")
                if func_name == "code_label_map":
                    res = lt.code_label_map(
                        tablename, dirs, value=val_cols[0], idxvars=key_cols[0], fn=fn_arg
                    )
                else:
                    res = lt.get_categorical_mapping(
                        fn=fn_arg,
                        tablename=tablename,
                        idxvars=key_cols[0],
                        dirs=dirs,
                        **{v: v for v in val_cols},
                    )
            replayed_ok = bool(res)
        except Exception:
            replayed_ok = False

    return {
        "status": "resolved" if not (missing_val or missing_key) else "missing_column",
        "selected_level": first_p.resolve().relative_to(_pkg_root()).as_posix(),
        "declaring_rung_count": len(declaring),
        "missing_value_cols": missing_val,
        "missing_key_cols": missing_key,
        "silent_value_fallthrough": bool(missing_val and later_val_hit),
        "silent_key_fallthrough": bool(missing_key and later_key_hit),
        "replayed_ok": replayed_ok,
    }


def audit_cascade_call_sites() -> dict[str, Any]:
    """Walk the AST of every ``.py`` file under ``lsms_library/`` (excluding this audit module)."""
    pkg_root = _pkg_root()
    py_files = sorted(
        p for p in pkg_root.rglob("*.py")
        if p.name != "_categorical_cascade_corpus_audit.py"
    )

    by_func: Counter[str] = Counter()
    by_bucket_func: Counter[tuple[str, str]] = Counter()
    cascade_sites: list[dict[str, Any]] = []
    expanded_wrapper_requests: list[dict[str, Any]] = []
    live_value_fallthroughs: list[dict[str, Any]] = []
    live_key_fallthroughs: list[dict[str, Any]] = []
    missing_column_sites: list[dict[str, Any]] = []
    absent_everywhere_sites: list[dict[str, Any]] = []

    skip_gcm_opts = {
        "fn", "tablename", "idxvars", "dirs", "asdict",
        "convert_categoricals", "encoding", "missing_ok",
    }

    for p in py_files:
        src = p.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=str(p))
        bucket, country, wave, rel = _classify_py_path(p, pkg_root)

        mod_env: dict[str, Any] = {}
        for stmt in tree.body:
            if (
                isinstance(stmt, ast.Assign)
                and len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)
            ):
                val = _ast_const(stmt.value, mod_env)
                if val is not _UNRESOLVED:
                    mod_env[stmt.targets[0].id] = val

        parent_map: dict[ast.AST, ast.AST] = {}
        for parent in ast.walk(tree):
            for child in ast.iter_child_nodes(parent):
                parent_map[child] = parent

        def _enclosing_func(n: ast.AST) -> ast.FunctionDef | None:
            cur = parent_map.get(n)
            while cur is not None:
                if isinstance(cur, ast.FunctionDef):
                    return cur
                cur = parent_map.get(cur)
            return None

        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            fname = _call_name(node)
            if fname not in AST_TARGET_CALLABLES:
                continue
            kw_names = {kw.arg for kw in node.keywords if kw.arg is not None}
            if fname == "df_data_grabber":
                if "orgtbl" not in kw_names:
                    a0 = _ast_const(node.args[0], mod_env) if node.args else _UNRESOLVED
                    if not (isinstance(a0, str) and a0.endswith(".org")):
                        continue

            by_func[fname] += 1
            by_bucket_func[(bucket, fname)] += 1

            if fname not in _CASCADE_CALLABLES:
                continue

            enc = _enclosing_func(node)
            local_env = dict(mod_env)
            if enc is not None:
                # Default parameter values act as static fallbacks when caller omits them
                n_args = len(enc.args.args)
                n_defs = len(enc.args.defaults)
                for a_node, d_node in zip(enc.args.args[n_args - n_defs:], enc.args.defaults):
                    dv = _ast_const(d_node, mod_env)
                    if dv is not _UNRESOLVED:
                        local_env[a_node.arg] = dv
                for kw_a, kw_d in zip(enc.args.kwonlyargs, enc.args.kw_defaults):
                    if kw_d is not None:
                        dv = _ast_const(kw_d, mod_env)
                        if dv is not _UNRESOLVED:
                            local_env[kw_a.arg] = dv
                for stmt in enc.body:
                    if (
                        isinstance(stmt, ast.Assign)
                        and len(stmt.targets) == 1
                        and isinstance(stmt.targets[0], ast.Name)
                    ):
                        val = _ast_const(stmt.value, local_env)
                        if val is not _UNRESOLVED:
                            local_env[stmt.targets[0].id] = val

            fn_arg: Any = lt.CATEGORICAL_MAPPING_FILE
            tablename: Any = None
            idx_node: ast.AST | None = None
            val_cols: list[str] = []
            is_dta = False

            if fname == "code_label_map":
                pos = [_ast_const(a, local_env) for a in node.args]
                kws = {kw.arg: _ast_const(kw.value, local_env) for kw in node.keywords if kw.arg is not None}
                tablename = pos[0] if len(pos) >= 1 else kws.get("tablename", _UNRESOLVED)
                vcol = pos[2] if len(pos) >= 3 else kws.get("value", "Label")
                idx_node = (
                    node.args[3]
                    if len(node.args) >= 4
                    else next((kw.value for kw in node.keywords if kw.arg == "idxvars"), None)
                )
                fn_arg = pos[4] if len(pos) >= 5 else kws.get("fn", lt.CATEGORICAL_MAPPING_FILE)
                if isinstance(vcol, str):
                    val_cols = [vcol]
            else:
                pos = [_ast_const(a, local_env) for a in node.args]
                kws_raw = {kw.arg: kw.value for kw in node.keywords if kw.arg is not None}
                kws = {k: _ast_const(v, local_env) for k, v in kws_raw.items()}
                star_kws = [_ast_const(kw.value, local_env) for kw in node.keywords if kw.arg is None]

                if len(pos) >= 1:
                    fn_arg = pos[0]
                elif "fn" in kws:
                    fn_arg = kws["fn"]
                if len(pos) >= 2:
                    tablename = pos[1]
                elif "tablename" in kws:
                    tablename = kws["tablename"]
                if len(node.args) >= 3:
                    idx_node = node.args[2]
                elif "idxvars" in kws_raw:
                    idx_node = kws_raw["idxvars"]

                if tablename is None and len(pos) == 1 and not kws and not star_kws:
                    is_dta = True
                elif isinstance(fn_arg, str) and fn_arg.lower().endswith(".dta"):
                    is_dta = True

                for k, v in kws.items():
                    if k not in skip_gcm_opts and isinstance(v, str):
                        val_cols.append(v)
                for sk in star_kws:
                    if isinstance(sk, dict):
                        for k, v in sk.items():
                            if k not in skip_gcm_opts and isinstance(v, str):
                                val_cols.append(v)

            key_cols = _extract_idxvar_source_cols(idx_node, local_env)
            site_rec: dict[str, Any] = {
                "bucket": bucket,
                "country": country,
                "wave": wave,
                "file": rel,
                "line": node.lineno,
                "func": fname,
                "enclosing": enc.name if enc else None,
                "is_dta": is_dta,
                "tablename": tablename if isinstance(tablename, str) else None,
                "fn": fn_arg if isinstance(fn_arg, str) else lt.CATEGORICAL_MAPPING_FILE,
                "key_cols": key_cols,
                "val_cols": val_cols,
                "check": None,
            }

            if not is_dta and country is not None and isinstance(tablename, str):
                dirs = _infer_search_dirs(country, wave, rel)
                chk = _check_request_against_rungs(
                    tablename=tablename,
                    fn_arg=site_rec["fn"],
                    key_cols=key_cols,
                    val_cols=val_cols,
                    dirs=dirs,
                    func_name=fname,
                )
                site_rec["check"] = chk
                if chk["silent_value_fallthrough"]:
                    live_value_fallthroughs.append(site_rec)
                if chk["silent_key_fallthrough"]:
                    live_key_fallthroughs.append(site_rec)
                if chk["status"] == "missing_column":
                    missing_column_sites.append(site_rec)
                elif chk["status"] == "absent_everywhere":
                    absent_everywhere_sites.append(site_rec)
            elif not is_dta and country is not None and tablename is _UNRESOLVED and enc is not None:
                # Wrapper expansion: inspect every in-file call to enc.name whose first arg resolves to a string
                param_names = [a.arg for a in enc.args.args]
                # Determine which parameter feeds tablename
                t_node = (
                    (node.args[0] if node.args else next((kw.value for kw in node.keywords if kw.arg == "tablename"), None))
                    if fname == "code_label_map"
                    else (node.args[1] if len(node.args) >= 2 else next((kw.value for kw in node.keywords if kw.arg == "tablename"), None))
                )
                t_param = t_node.id if isinstance(t_node, ast.Name) and t_node.id in param_names else None
                t_idx = param_names.index(t_param) if t_param is not None else None
                if t_idx is not None:
                    dirs = _infer_search_dirs(country, wave, rel)
                    for n2 in ast.walk(tree):
                        if not isinstance(n2, ast.Call) or _call_name(n2) != enc.name:
                            continue
                        if n2 is node:
                            continue
                        c_pos = [_ast_const(a, mod_env) for a in n2.args]
                        c_kws = {kw.arg: _ast_const(kw.value, mod_env) for kw in n2.keywords if kw.arg is not None}
                        if t_idx < len(c_pos):
                            w_tbl = c_pos[t_idx]
                        else:
                            w_tbl = c_kws.get(t_param, _UNRESOLVED)
                        if not isinstance(w_tbl, str):
                            continue
                        # Bind key/value overrides if passed by caller
                        call_env = dict(local_env)
                        for p_i, p_name in enumerate(param_names):
                            if p_i < len(c_pos) and c_pos[p_i] is not _UNRESOLVED:
                                call_env[p_name] = c_pos[p_i]
                        for k_name, k_val in c_kws.items():
                            if k_val is not _UNRESOLVED:
                                call_env[k_name] = k_val
                        w_keys = _extract_idxvar_source_cols(idx_node, call_env)
                        w_vals = list(val_cols)
                        if not w_vals:
                            # Re-evaluate value param in call_env
                            for kw in node.keywords:
                                if kw.arg is None:
                                    sk = _ast_const(kw.value, call_env)
                                    if isinstance(sk, dict):
                                        for k, v in sk.items():
                                            if k not in skip_gcm_opts and isinstance(v, str):
                                                w_vals.append(v)
                            if fname == "code_label_map" and not w_vals:
                                w_vals = ["Label"]
                        w_chk = _check_request_against_rungs(
                            tablename=w_tbl,
                            fn_arg=site_rec["fn"],
                            key_cols=w_keys,
                            val_cols=w_vals,
                            dirs=dirs,
                            func_name=fname,
                        )
                        exp_rec = {
                            "bucket": bucket,
                            "country": country,
                            "wave": wave,
                            "file": rel,
                            "wrapper": enc.name,
                            "wrapper_line": node.lineno,
                            "caller_line": n2.lineno,
                            "func": fname,
                            "tablename": w_tbl,
                            "key_cols": w_keys,
                            "val_cols": w_vals,
                            "check": w_chk,
                        }
                        expanded_wrapper_requests.append(exp_rec)
                        if w_chk["silent_value_fallthrough"]:
                            live_value_fallthroughs.append(exp_rec)
                        if w_chk["silent_key_fallthrough"]:
                            live_key_fallthroughs.append(exp_rec)
                        if w_chk["status"] == "missing_column":
                            missing_column_sites.append(exp_rec)

            cascade_sites.append(site_rec)

    org_sites = [s for s in cascade_sites if not s["is_dta"]]
    dta_sites = [s for s in cascade_sites if s["is_dta"]]
    static_org_sites = [s for s in org_sites if s["tablename"] is not None]
    dynamic_org_sites = [s for s in org_sites if s["tablename"] is None]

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
            "country_static_replayed": sum(
                1 for s in static_org_sites
                if s["check"] is not None and s["check"]["replayed_ok"]
            ),
            "country_static_checked": sum(1 for s in static_org_sites if s["check"] is not None),
            "wrapper_expanded_requests": len(expanded_wrapper_requests),
            "wrapper_expanded_replayed": sum(
                1 for r in expanded_wrapper_requests if r["check"]["replayed_ok"]
            ),
        },
        "live_value_fallthroughs": live_value_fallthroughs,
        "live_key_fallthroughs": live_key_fallthroughs,
        "missing_column_sites": missing_column_sites,
        "absent_everywhere_sites": absent_everywhere_sites,
    }


def audit_yaml_mappings() -> dict[str, Any]:
    """Scan every ``data_info.yml`` / ``data_scheme.yml`` using ``country.load_yaml``."""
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
        wave = rel.parts[1] if len(rel.parts) >= 4 and rel.parts[1] != "_" else None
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
                                    "wave": wave,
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

    # Resolve every YAML categorical reference against Wave/Country.categorical_mapping
    for ref in cat_refs:
        cname = ref["country"]
        wname = ref["wave"]
        if cname not in country_cache:
            country_cache[cname] = ll.Country(cname, preload_panel_ids=False)
        c = country_cache[cname]
        wcm = c[wname].categorical_mapping if wname and wname in c.waves else c.categorical_mapping
        tname = ref["table"]
        kcol = ref["key_col"]
        vcol = ref["val_col"]
        if tname not in wcm:
            issues.append({"kind": "missing_table", **ref})
            continue
        df = wcm[tname]
        if df.shape[0] == 0 or kcol not in df.columns or vcol not in df.columns:
            issues.append({
                "kind": "missing_column_or_empty",
                "columns": list(df.columns),
                "shape": df.shape,
                **ref,
            })

    return {
        "yaml_parse_errors": yaml_errors,
        "total_mapping_entries": total_entries,
        "categorical_table_refs": len(cat_refs),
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
    """Measure exact ``_BUILD_TRANSFORMS`` and ``framework_imports_fingerprint``
    sensitivity for every categorical-mapping callable across all registered
    countries, tables, and waves.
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
            wpys = tuple(sorted(str(p) for p in wdir.glob("*.py"))) if wdir.is_dir() else ()
            wq = _pys_qnames(wpys)
            wave_q[w] = wq
            for target in CACHE_PROBE_CALLABLES:
                if target in wq:
                    wave_py_hits[target].add((cname, w))

        union_fw = set(cq)
        for w in c.waves:
            union_fw |= wave_q[w]

        for tbl in c.data_scheme:
            total_country_tables += 1
            bt_tbl = _btf_qnames(tbl)
            for w in c.waves:
                total_wave_tables += 1
                w_fw = cq | wave_q[w]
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
    - ``'option_b'``: emit :class:`CategoricalMappingWarning` disclosing the missing
      column(s) and the lower rung being fallen through to, then continue the cascade.
    """
    if policy not in ("baseline", "option_a", "option_b"):
        raise ValueError(f"Unknown policy {policy!r}")

    if policy == "baseline":
        res = lt.get_categorical_mapping(
            fn=fn, tablename=tablename, idxvars=idxvars, dirs=dirs,
            **{value_col: value_col},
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
            # Find lower rung if any
            lower_hit = None
            for d_low in rungs[k + 1:]:
                if levels:
                    hit = lt.categorical_level_table_file(d_low, tablename)
                else:
                    c_low = Path(d_low) / fn
                    hit = c_low if c_low.is_file() and lt._org_declares_table(c_low, tablename) else None
                if hit is not None:
                    lower_hit = hit
                    break
            where_next = (
                f"would silently fall through to {lower_hit}"
                if lower_hit is not None
                else "would be reported as absent"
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
            path, idxvars, orgtbl=tablename, encoding="utf-8", **{value_col: value_col}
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
