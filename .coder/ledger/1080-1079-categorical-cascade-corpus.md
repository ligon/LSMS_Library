# Prior-Art Ledger — GH #1080 & GH #1079 (Full-Corpus Categorical Cascade Census & Blast-Radius Audit)

> Per-task ledger inheriting `STANDING.md §0`, `CLAUDE.md`, and `lsms_library/data_info.yml`.
> Read-only diagnostic & test sweep; 0 framework/country files modified, 0 cache hashes moved.

**Search tier used:** ripgrep + git + Python AST / runtime introspection (floor). GitNexus was not required.
**Commit anchor:** `ae1792a243f603ce9269a035233b84ca93b21297`.

## §1 Task, restated
Expand the 2026-11-26 ISA-8-only categorical cascade audit (`#1080` read-time empty-table silent override and `#1079` non-empty cascade table missing requested value/key column silent fallthrough) to the full corpus across the cross-country global level, all 38 registered countries (`lsms_library.countries()`: 8 ISA + 30 non-ISA), and all 11 unregistered directories under `countries_root()`. Measure exact level/file/table/AST/YAML/shadow counts, empirically verify the `#1080` & `#1079` cache-hash dependency closures in `lsms_library/_build_registry.py` and `lsms_library/country.py`, and compare Option (a) refusal vs Option (b) warning blast radii without modifying any production framework or country file.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `global_categorical_level`, `categorical_mapping_files`, `categorical_level_table_file`, `_org_declares_table` | `lsms_library/local_tools.py:3261-3310` | Canonical level/file discovery (`categorical_mapping.org` and `categorical_mapping/*.org`) and within-level conflict check (GH #953) | `tests/test_categorical_mapping_resolution.py` | reuse |
| `load_categorical_level` | `lsms_library/local_tools.py:3362` | Read-time loader for one level; returns `{name: DataFrame}` including empty frames (GH #1080 target) | `tests/test_categorical_mapping_empty_table.py` | reuse (inspect) |
| `_raise_if_declared_empty`, `EmptyCategoricalTableError` | `lsms_library/local_tools.py:3239, 3437` | GH #1036 cascade empty-table refusal (`RuntimeError`, escapes `KeyError` rung loop) | `tests/test_categorical_mapping_empty_table.py` | reuse |
| `get_categorical_mapping`, `_get_categorical_mapping`, `_get_packaged_categorical_mapping`, `code_label_map` | `lsms_library/local_tools.py:3515-3766` | Wave -> country -> global cascade resolvers (GH #674, #953, #1036; GH #1079 target) | `tests/test_categorical_mapping_resolution.py`, `tests/test_categorical_mapping_empty_table.py` | reuse (inspect) |
| `df_data_grabber`, `df_from_orgfile`, `all_dfs_from_orgfile`, `_all_dfs_from_org_lines` | `lsms_library/local_tools.py:3013, 3860, 5923, 5951` | Sanctioned Org table parsers (single-table and all-table, with `#+key:` validation) | `tests/test_categorical_key_resolver.py` | reuse |
| `_ADDITIVE_CATEGORICAL_TABLES`, `_categorical_key_column`, `_row_union_categorical`, `_merge_categorical_tables` | `lsms_library/country.py:1611, 1648, 1711, 1812` | Canonical key resolver (GH #928) and global/country read-time merge (row-union for additive tables, whole-table override otherwise) | `tests/test_categorical_key_resolver.py`, `tests/test_categorical_merge.py` | reuse |
| `Wave.column_mapping`, `Wave.categorical_mapping`, `Country.categorical_mapping`, `Country._apply_categorical_mappings` | `lsms_library/country.py:2715, 2870, 4444, 5874` | YAML `mapping:`/`mappings:` consumer, wave/country read-time level loaders, and API-time auto-apply | `tests/test_categorical_mapping_resolution.py`, `tests/test_gh1288_categorical_generation.py` | reuse (inspect) |
| `Wave._input_hash`, `Country._table_cache_hash`, `_BUILD_TRANSFORMS`, `_closure_parts`, `build_transforms_fingerprint`, `framework_imports_fingerprint` | `lsms_library/country.py:2531, 7026`; `lsms_library/_build_registry.py:67, 795, 830, 860` | L2 cache content-hash and build-path closure fingerprinting (v0.8.0) | `tests/test_build_transform_hash.py` | reuse |
| `lsms_library/_categorical_cascade_corpus_audit.py` | new unimported module | Read-only full-corpus Parts A/B/C census, cache-hash closure probe, and Option A/B prototypes | `tests/test_gh1080_1079_categorical_cascade_corpus.py` | new (unimported diagnostic) |

## §3 Definitions & conventions in force
- **Sanctioned IO & key resolution**: `STANDING.md §4`; categorical key columns MUST resolve via `country._categorical_key_column` (GH #928), never ad-hoc positional column picks.
- **Level model & whole-table vs additive merge**: `local_tools.get_categorical_mapping` docstring (GH #953) and `tests/test_categorical_mapping_resolution.py` (global `u.org`, `harmonize_assets.org`, `harmonize_education.org` are additive; `ehcvm_units.org` is `data_info-mappings`; `canonical_education_labels.org` and `canonical_housing_labels.org` are documentation-of-record).
- **Empty declared table contract (GH #1036)**: `tests/test_categorical_mapping_empty_table.py` — cascade raises `EmptyCategoricalTableError` (`RuntimeError`); read-time loader (`load_categorical_level`) and missing-column cascade fallthrough (`#1079`) were pinned `REPORT-ONLY` residuals.
- **Country `CONTENTS.org` documentation checked (Dispatcher Rule #5)**:
  - `lsms_library/countries/GhanaLSS/_/CONTENTS.org` L3380-3431 (Trap 1 bare `get_categorical_mapping` empty dict, fixed GH #674), L3435-3625 (Trap 2 GLSS3/GLSS4 `relationship` scheme vs country `relationship` harmonization table under GH #797; L3607-3614 explicitly documents that the country `relationship` table lacks `Code` so a missing wave table returns `{}` rather than mis-decoding), L3832 & L4756-4814 (GH #1082 / PR #2678 disambiguating Section 12 `FOODCD` into `FOODCD_12A` / `FOODCD_12B`), L2156-2202 (`_/unit_labels.org` non-cascade unit axis).
  - `lsms_library/countries/Ethiopia/_/CONTENTS.org` L2864-2893 (crop code 9/19/86 meaning shift across waves — explains the intentional unnamed prose table at `Ethiopia/_/categorical_mapping.org:809`).
  - `lsms_library/countries/GhanaSPS/_/CONTENTS.org` L1875 (`_/units.org` `harmonizedunit` non-cascade ISO-8859-1 unit table).
  - `lsms_library/countries/Senegal/_/CONTENTS.org` L543-553 (`_/categorical_mapping.org` `u` + legacy ISO-8859-1 `_/units.org`).
  - `lsms_library/countries/Peru/_/CONTENTS.org` L929-931 (`REG02.b06` language table — explains the intentional unnamed prose table at `Peru/_/categorical_mapping.org:269`).

## §4 Invariants & assumptions
- `STANDING.md §4` applies in full; 100% source-free (no DVC/S3/microdata reads).
- **Zero cache-hash movement for this diagnostic PR**: `lsms_library/_categorical_cascade_corpus_audit.py` is unimported by runtime code and excluded from every `_BUILD_TRANSFORMS` closure.
- **Empirical cache-hash finding for maintainer scheduling (Part C)**:
  - `load_categorical_level`, `all_dfs_from_orgfile`, `_all_dfs_from_org_lines`, `Country.categorical_mapping`, `Wave.categorical_mapping`, `_merge_categorical_tables`, `_row_union_categorical`, and `_categorical_key_column` are ALL reachable from 5 `@build_transform` roots (`Wave.grab_data` -> `Wave.column_mapping` -> `self.categorical_mapping`), so editing ANY of them for `#1080` moves **640/640 country-table hashes (100%)** and **2,767/2,767 wave-table hashes (100%)**.
  - `get_categorical_mapping`, `_get_categorical_mapping`, `code_label_map`, and `_raise_if_declared_empty` are in **0** `_BUILD_TRANSFORMS` roots, but are folded into `framework_imports_fingerprint` by country/wave `_/*.py` build scripts: editing `_get_categorical_mapping` moves **382/640 country-table hashes (13 countries)** / **1,797/2,767 wave-table hashes**; editing `code_label_map` moves **166/640 (6 countries)** / **789/2,767**; editing a shared helper called by both (like `_raise_if_declared_empty` or a new `#1079` column guard) moves **392/640 (14 countries)** / **1,873/2,767**.
  - Even `Country._apply_categorical_mappings` moves **278/640 country-table hashes** / **672/2,767 wave-table hashes** via `framework_imports_fingerprint` (`_apply_build_categorical_mappings` and `ehcvm.served_unit_labels` / `food_acquired_ehcvm`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Level/file discovery & Org parsing | reuse | `local_tools.global_categorical_level`, `categorical_mapping_files`, `load_categorical_level`, `df_from_orgfile`, `all_dfs_from_orgfile` |
| Categorical key column resolution | reuse | `country._categorical_key_column` (GH #928) |
| YAML parsing (`!make`-aware) | reuse | `country.load_yaml` |
| Build-closure inspection | reuse | `_build_registry._BUILD_TRANSFORMS`, `_closure_parts`, `_is_build_callable` |
| Full-corpus census & Option A/B simulator | new (unimported module) | Diagnostic-only surface; must stay unimported to move 0 cache hashes |

## §6 Open questions for the human
- **Scheduling `#1080` & `#1079` against L2 cache invalidation**: Neither `#1080` (640/640 country-tables via BTF) nor `#1079` (392/640 country-tables via `framework_imports_fingerprint`) is a 0-hash edit. Should both be bundled into a planned cache-moving release window (Option A refusal, 0 current corpus breakages), or should pure-reporting/guard helpers be explicitly evaluated for `_build_registry._EXCLUDED_CALLABLES`?
- **Latent `#1079` column-gap policy**: Confirm whether Option (a) (`MissingCategoricalColumnError`, raising on both missing value and missing key columns) is preferred over Option (b) (`CategoricalMappingWarning` + fallthrough) given 0 live corpus hits and 13 latent multi-level column-gap surfaces (9 in `GhanaLSS`, 4 in `Malawi`/`Mali`/`Nigeria`/`Uganda` `u`).

---
### Phase 3 — verification
- `lsms_library._categorical_cascade_corpus_audit.audit_cascade_org_corpus` — `OK (anchored on §2, §3, §5)`: reuses `global_categorical_level`, `categorical_mapping_files`, `load_categorical_level`, `df_from_orgfile`, `all_dfs_from_orgfile`, and `Country`/`Wave.categorical_mapping`.
- `lsms_library._categorical_cascade_corpus_audit.audit_cascade_call_sites` — `OK (anchored on §2, §5)`: AST-scans all 1,069 `.py` files and replays `get_categorical_mapping` / `code_label_map` directly.
- `lsms_library._categorical_cascade_corpus_audit.audit_yaml_mappings` — `OK (anchored on §2, §5)`: reuses `country.load_yaml` (0 parse errors across all `data_info.yml` / `data_scheme.yml`).
- `lsms_library._categorical_cascade_corpus_audit.audit_multi_level_shadows` — `OK (anchored on §2, §3, §5)`: reuses `country._categorical_key_column` (no positional column picks).
- `lsms_library._categorical_cascade_corpus_audit.probe_categorical_cache_hash_closures` — `OK (anchored on §2, §4, §5)`: unpacks `_build_registry._BUILD_TRANSFORMS.items()` and mirrors `framework_imports_fingerprint` AST resolution.
- `lsms_library._categorical_cascade_corpus_audit.simulate_empty_table_policy` / `simulate_missing_column_policy` — `OK (anchored on §3, §4)`: pure read-only prototypes with 0 runtime wiring and 0 cache-hash movement.

### Integration review of #2746

The totals above describe the original tree. CI combined cde2024dd with a
larger package and counted 1,074 Python files. The source-only comparison
against 6ea2b4e78 identifies ten added modules and twenty more target calls.
Measure coverage independently from the installed checkout's declarations,
AST, YAML and live framework import paths. Retain the named exceptions,
column-gap identities and empirical hash controls. Report every unreplayed
request and test unknown table names in direct and expanded calls. These
changes are confined to this ledger, the isolated diagnostic and its tests.
The runtime resolvers and both policy decisions remain unchanged.
