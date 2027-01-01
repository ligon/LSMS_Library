# Prior-Art Ledger — GH #1082 within-file duplicate `#+name:` conflict rule

> Inherits the repo §0 baseline in `.coder/ledger/STANDING.md` and follows on
> from `.coder/ledger/1082-956-ghanalss-food-maps.md` (which resolved the two
> GLSS1/GLSS2 `FOODCD` duplicates in PR #2678 and deferred the general
> within-file conflict rule to a framework change).

**Search tier used:** ripgrep + git (floor). GitNexus was not run.

## §1 Task, restated

Extend :class:`~lsms_library.local_tools.CategoricalMappingConflictError` from
cross-file duplicates within one categorical-mapping level (GH #953) to
within-file duplicate `#+name:` table declarations in both Org readers
(`df_from_orgfile` and `all_dfs_from_orgfile` / `_all_dfs_from_org_lines`), so
that neither reader silently selects the first or last copy and the
`get_categorical_mapping` / `code_label_map` cascade never swallows a
within-file duplicate as absent or empty.

## §2 Existing machinery (this task's area)

Line anchors are relative to `lsms_library/local_tools.py` at `fc42f3ab4`.

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `CategoricalMappingConflictError` | `lsms_library/local_tools.py:3183` | `RuntimeError` subclass raised when one level declares a table across multiple files (GH #953); deliberately escapes cascade `KeyError`/`ValueError` handlers | `tests/test_categorical_mapping_resolution.py`, `tests/test_1081_derived_categorical_errors.py` | reuse (extend docstring) |
| `_org_declares_table` | `lsms_library/local_tools.py:3280` | Case-insensitive `#+name:` membership test used by `categorical_level_table_file` and `_raise_if_declared_empty` | `tests/test_categorical_mapping_resolution.py`, `tests/test_categorical_mapping_empty_table.py` | extend via shared `_org_name_from_line` |
| `categorical_level_table_file` | `lsms_library/local_tools.py:3288` | Finds the single file in a level declaring `tablename`; raises `CategoricalMappingConflictError` on cross-file duplicates | `tests/test_categorical_mapping_resolution.py` | reuse |
| `load_categorical_level` | `lsms_library/local_tools.py:3362` | Loads all tables in a level via `all_dfs_from_orgfile` or `_all_dfs_from_org_lines` (`_snapshot`); checks cross-file duplicates case-insensitively (`key = name.lower()`) and only catches `(ValueError, OSError, ParserError)` for `on_unreadable` | `tests/test_categorical_mapping_resolution.py`, `tests/test_gh1288_categorical_generation.py` | reuse |
| `_raise_if_declared_empty` | `lsms_library/local_tools.py:3431` | Raises `EmptyCategoricalTableError` on zero-row declared tables in the cascade error path (GH #1036) | `tests/test_categorical_mapping_empty_table.py` | reuse (conflict fires first in `df_from_orgfile`) |
| `get_categorical_mapping` / `code_label_map` | `lsms_library/local_tools.py:3515` / `:3692` | Wave -> country -> global cascade calling `df_data_grabber(..., orgtbl=tablename)` -> `df_from_orgfile`; catches `(FileNotFoundError, KeyError[, ValueError])` | `tests/test_categorical_mapping_resolution.py`, `tests/test_categorical_mapping_empty_table.py` | reuse (update docstring) |
| `df_from_orgfile` | `lsms_library/local_tools.py:3860` | Single-table Org reader; previously warned `"More than one table..."` and returned first copy when `len(names) > 1` | `tests/test_orgfile_missing_table.py`, `tests/test_ghanalss_food_maps.py` | extend (raise `CategoricalMappingConflictError`) |
| `all_dfs_from_orgfile` / `_all_dfs_from_org_lines` | `lsms_library/local_tools.py:5923` / `:5953` | Multi-table Org reader powering `load_categorical_level` and `Country`/`Wave.categorical_mapping`; previously overwrote `tables[table_name]` silently (last wins) | `tests/test_categorical_key_resolver.py`, `tests/test_gh1288_categorical_generation.py` | extend (raise `CategoricalMappingConflictError`) |

## §3 Definitions & conventions in force

- `STANDING.md §3` and `lsms_library/local_tools.py:3183-3260`: typed parser
  errors (`CategoricalMappingConflictError`, `CategoricalKeyDeclarationError`,
  `EmptyCategoricalTableError`) inherit directly from `RuntimeError` so neither
  the cascade rung loops nor `load_categorical_level(on_unreadable=...)` nor
  derived-table dispatch (GH #1081) can swallow them.
- `GhanaLSS/_/CONTENTS.org:3962-3963` and `:4886-4900` (GH #1082): records the
  historical divergence where duplicate `FOODCD` in GLSS1/GLSS2 caused
  `df_from_orgfile` to warn and return 12A while `all_dfs_from_orgfile`
  silently kept 12B.
- `lsms_library/local_tools.py:3860` & `tests/test_orgfile_missing_table.py`:
  `name=None` reads the first table in the file; a missing explicit `name`
  raises `KeyError` (GH #461).

## §4 Invariants & assumptions

- `STANDING.md §4` applies.
- Both Org readers and `_org_declares_table` must use the same case-insensitive
  `#+name:` recognition rule (`_org_name_from_line`, matching
  `load_categorical_level`'s `key = name.lower()`).
- In `df_from_orgfile`, the duplicate check runs *before* reading any rows, so
  an empty first copy followed by a populated second copy raises
  `CategoricalMappingConflictError` rather than `EmptyCategoricalTableError` or
  `IndexError`.
- `df_from_orgfile(orgfn, name=None)` keeps its documented first-table behavior.
- In `_all_dfs_from_org_lines`, checking duplicates covers both
  `all_dfs_from_orgfile` and `load_categorical_level(..., _snapshot=...)`.
- All shipped `.org` files in `lsms_library/` (52 `categorical_mapping_files`
  across 172 levels / 40 countries + global, and all 383 non-`CONTENTS.org`
  `.org` files) contain 0 within-file duplicate `#+name:` declarations today.
- `df_from_orgfile`, `all_dfs_from_orgfile`, and `_all_dfs_from_org_lines` sit
  inside `_BUILD_TRANSFORMS` closures (16 edges across 6 tagged transforms), so
  `build_transforms_fingerprint` rotates automatically; `LSMS_CACHE_SCHEMA`
  does not need a bump because 0 valid shipped tables change output.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Exception class | reuse `CategoricalMappingConflictError` | Already a `RuntimeError` outside cascade / `on_unreadable` / derived-dispatch catches (GH #953, #1081). |
| `#+name:` line parser | new private helper `_org_name_from_line` | Single source of truth across `_org_declares_table`, `df_from_orgfile`, and `_all_dfs_from_org_lines` so whitespace/case semantics cannot drift. |
| Within-file conflict check | extend `df_from_orgfile` and `_all_dfs_from_org_lines` | Closes both divergent paths (first-wins warning vs. last-wins silent overwrite) including the `_snapshot` read-time path. |

## §6 Open questions for the human

- None. (`tests/test_categorical_mapping_empty_table.py:251` still carries an
  old `@pytest.mark.filterwarnings("ignore:More than one table with FOODCD")`
  marker from before PR #2678; harmless no-op and outside this task's owned
  files.)

---
### Phase 3 — verification

- `_org_name_from_line` — OK (anchored on §2, §4): single parser shared by
  `_org_declares_table`, `df_from_orgfile`, and `_all_dfs_from_org_lines`.
- `df_from_orgfile` — OK (anchored on §2, §3, §4): raises
  `CategoricalMappingConflictError` with file path, name, and 1-based line
  numbers before row parsing; preserves `name=None` and `KeyError` on missing
  names.
- `_all_dfs_from_org_lines` / `all_dfs_from_orgfile` — OK (anchored on §2, §4):
  tracks case-folded `#+name:` declarations and raises
  `CategoricalMappingConflictError` before overwriting, covering both direct
  and `_snapshot` `load_categorical_level` paths.
- `tests/test_gh1082_org_within_file_duplicate.py` — OK (anchored on §3, §4):
  pins exact/case/whitespace duplicates, empty-first + populated-second refusal,
  `name=None` preservation, cascade non-swallowing across wave/country/global
  and explicit `fn`, 40-country full-repo `.org` parse sweep, and
  `_BUILD_TRANSFORMS` closure coupling.
