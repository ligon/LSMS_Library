# Prior-Art Ledger — fw27-test-and-make-pins (issues 2310, 2145, 2259, 2253, 2257, 2429)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md`.

**Search tier used:** ripgrep+git floor (`read_file` + AST/regex scans across `lsms_library/` and `tests/`).

## §1 Task, restated
Address five zero-hash framework and CI-flake issues on `development`:
1. **Issues 2310 & 2145**: `tests/test_gh1032_readonly_dvc_runtime.py::test_live_uncommitted_sidecar_and_config_local_are_used` runs `git commit` immediately before entering `_readonly(root)`, allowing background git auto-maintenance/GC to remove a transient file under `.git/` between `root.rglob("*")` and `p.stat()`. Disable `gc.auto` and `maintenance.auto` on the fixture's git invocations without weakening `_readonly`.
2. **Issue 2259**: `tests/test_gh1562_coping_build.py::test_the_served_2018_sets_are_the_grid_positives` reads `data_root() / country / 'var' / 'shocks.parquet'` directly off disk while a concurrent xdist worker running another test file can overwrite `var/shocks.parquet` with a single-wave build lacking `HowCopedSet`. Isolate the test's L2 cache root via `LSMS_DATA_DIR` in `tmp_path` (preserving the module-level L1 `_DVC_CACHE_DIR`).
3. **Issue 2253**: Six reviewed `crop_production.py` sha256 pins in `country._MALI_CROP_MAKE_SCRIPT_DIGESTS` (`2017-18`) and `country._ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS` (`2011-12`, `2013-14`, `2015-16`, `2018-19`, `2021-22`) went stale after reviewed non-date commits. Verify diffs leave crop-month date receipts untouched, renew the six pins, and add a permanent unit test pinning all eleven entries.
4. **Issue 2257**: When a wave script raises inside `make` (or direct script execution in `_build_wave_script_target`), `_run_wave_script_command` raises `subprocess.CalledProcessError` without capturing stderr onto a note, so callers and `Feature()`'s `Failed to load` warning see only `CalledProcessError` and not the child's Python exception / stderr tail. Capture stderr, re-emit it verbatim via `_reemit_make_stderr`, attach a concise note naming the child failure on `CalledProcessError`, and surface `__notes__` in `Feature.__call__`'s per-country failure warning.
5. **Issue 2429**: `missing_codes._PENDING` holds missing-code reports from country/wave script reads (`_SCOPE.get() is None` and `_in_country_script()`) and never scopes them to the executing `__main__` script or blocks in-process `Country` API calls (`_SCOPE.get() is not None`) from claiming them. Scope `_PENDING` ownership to the active `__main__` module instance and file path, and claim `_PENDING` in `audit_for_write` only when writing outside `table_scope`/`wave_scope` inside that same country script.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_readonly` | `tests/test_gh1032_readonly_dvc_runtime.py:35` | Snapshots modes of `[root, *root.rglob("*")]` and strips write bits | yes | reuse unchanged |
| `test_real_rounds` | `tests/test_required_column_absent.py:284` | Isolates `LSMS_DATA_DIR` in `tmp_path` + `data_root.cache_clear()` while reusing warm `_DVC_CACHE_DIR` | yes | reuse pattern for 2259 |
| `_MALI_CROP_MAKE_SCRIPT_DIGESTS`, `_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS` | `lsms_library/country.py:14840, 14918` | Reviewed sha256 pins admitting strict-Make crop-month ownership; in `_EXCLUDED_CONSTANTS` (`_build_registry.py:574-575`) | Makefile pin only (`test_gh2009_mali_ehcvm_plot_labor.py`) | extend (renew 6 pins + add script pin test) |
| `_reemit_make_stderr` | `lsms_library/country.py:306` | Replays captured `bytes \| str` diagnostics to `sys.stderr` without losing non-UTF8 bytes | yes (`test_gh1288*`) | reuse in `_run_wave_script_command` |
| `_run_wave_script_command`, `_run_forced_note`, `_build_wave_script_target` | `lsms_library/country.py:330, 449, 373` | Excluded wave-script runner (`_EXCLUDED_CALLABLES`, `_build_registry.py:249`); attaches `_WAVE_GATE_REFUSAL` note on `CalledProcessError` | yes (`test_gh2079_script_wave_stamp.py`) | extend with child stderr note |
| `Feature.__call__` per-country `except Exception` | `lsms_library/feature.py:1802` | Emits `Failed to load <table> for <country>: <Type>: <e>` warning | yes (`test_gh1906_feature_audit_harness.py`) | extend to append `e.__notes__` when present |
| `_PENDING`, `record`, `_pick_up_stamp`, `audit_for_write`, `_in_country_script` | `lsms_library/missing_codes.py:1147, 1195, 1250, 1261, 1272` | Excluded missing-code reporting helpers (`_build_registry.py:474-498, 564`) | yes (`tests/test_missing_codes.py`) | extend to bind `_PENDING` to active `__main__` and `_SCOPE is None` |

## §3 Definitions & conventions in force
- Build-fingerprint exclusion boundary: `_build_registry._EXCLUDED_CALLABLES` (`lsms_library/_build_registry.py:249, 474-498`) and `_EXCLUDED_CONSTANTS` (`lsms_library/_build_registry.py:564, 574-576`). `missing_codes.apply_on_read` and `missing_codes.decode` are fingerprinted and MUST NOT be edited here; `country._build_wave_script_target` and `missing_codes.{record,_pick_up_stamp,audit_for_write,_in_country_script}` are excluded, so edits inside them move 0 build/table/wave hashes.
- Multi-output script stamping: a single country or wave script execution may write multiple parquets (e.g. `Uganda/_/nutrition.py` writing `fct.parquet` and `nutrition.parquet`, and `tests/test_missing_codes.py:464` `test_script_reads_are_stamped_into_every_write`), and every parquet written by that script execution must carry its `_PENDING` reports.

## §4 Invariants & assumptions
- `_readonly` in `tests/test_gh1032_readonly_dvc_runtime.py` must not swallow `FileNotFoundError`, because missing-file tolerance would weaken the read-only source-tree invariant (issue 2310).
- `_run_wave_script_command` must re-emit captured child stderr verbatim to `sys.stderr` on both zero and nonzero exit so callers/logs observing stderr see identical output (`lsms_library/country.py:331`).
- `Feature.__call__`'s warning prefix `"Failed to load {self.table_name} for {name}: {type(e).__name__}: {e}"` is matched by `bench/feature_audit` (`tests/test_gh1906_feature_audit_harness.py:36-75, 484-493`), so any note suffix must preserve that prefix and only appear when `getattr(e, "__notes__", None)` is non-empty.
- Zero cache hashes (`Country._table_cache_hash`, `Wave._input_hash`, `build_transforms_fingerprint`, `food_imputation_fingerprint`) may move across all 40 countries.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Git fixture maintenance flags | extend | Add `-c gc.auto=0 -c maintenance.auto=false` (and repo config) to `git` commands in `tests/test_gh1032_readonly_dvc_runtime.py` |
| Isolated L2 cache root in `test_gh1562_coping_build.py` | reuse | Follow `tests/test_required_column_absent.py:288` (`LSMS_DATA_DIR` -> `tmp_path` + `data_root.cache_clear()`) |
| Crop script sha256 pins + pin test | extend | Renew 6 digests in `country.py` and add `tests/test_gh2253_crop_make_script_pins.py` using `cached_file_hash` |
| Wave-script child stderr note | extend | Reuse `_reemit_make_stderr` in `_run_wave_script_command` + extract concise child exception/stderr tail note onto `CalledProcessError` |
| `_PENDING` script-execution ownership | extend | Keep `_PENDING: list[dict]` intact for existing callers/tests; add excluded `_sync_pending()` tracking `(weakref(main), abspath(main.__file__))` and gate `audit_for_write` claiming on `_SCOPE.get() is None and _in_country_script()` |

## §6 Open questions for the human
- None; all five items are authorized P1 bug/flake fixes with clear contracts.

---
### Phase 3 — verification (fill at task end)
- `tests/test_gh1032_readonly_dvc_runtime.py` — OK (anchored on §1, §4): disables git auto-GC/maintenance without weakening `_readonly`.
- `tests/test_gh1562_coping_build.py` — OK (anchored on §2): isolates per-test `LSMS_DATA_DIR` while reusing warm L1 `_DVC_CACHE_DIR`.
- `_MALI_CROP_MAKE_SCRIPT_DIGESTS`, `_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS` — OK (anchored on §2, §3): 6 reviewed non-date pins updated, pinned by `tests/test_gh2253_crop_make_script_pins.py`, 0 hashes moved.
- `_run_wave_script_command`, `_child_stderr_note`, `Feature.__call__` — OK (anchored on §2, §4): re-emits stderr verbatim, attaches child exception/stderr note on `CalledProcessError`, and surfaces notes in `Feature()` warnings, 0 hashes moved.
- `missing_codes._sync_pending`, `record`, `_pick_up_stamp`, `audit_for_write` — OK (anchored on §2, §3): scopes `_PENDING` to active `__main__` execution and blocks `_SCOPE is not None` API builds from claiming outer script reads, 0 hashes moved.
