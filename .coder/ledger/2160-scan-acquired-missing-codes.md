# Prior-Art Ledger — 2160 scan acquired files for missing-value codes (Ruling 5 of #1983)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md` and the phase-1/2
> missing-code design in `.coder/ledger/1983-missing-codes.md` (especially `§3` R5,
> `§5.6 Acquisition hook`, `§5.7 Cache cost`, and `§5.8 Prioritisation`).

**Search tier used:** ripgrep + git (floor). Line anchors verified against commit `7742cbcd4`.

## §1 Task, restated

When a maintainer acquires a new survey wave or refreshes an existing wave through
`add_wave` or `populate_and_push`, newly landed raw survey files sit in
`countries/{Country}/{wave}/Data/` (or `Data/<subdir>/`) before `push_to_cache_batch`
pushes them to DVC/S3. Ruling 5 of GH #1983 (tracked as GH #2160) requires scanning
those newly landed files **before push**, writing deterministic, privacy-safe review
artifacts under `data_root()/missing_code_review/{country}/{wave}/`, and printing a
concise summary — without ever auto-editing `countries/{Country}/_/` config and
without moving any `Wave._input_hash`, `Country._table_cache_hash`, or
`build_transforms_fingerprint`. Maintainers must also be able to invoke the exact same
per-field `max`/`sum`/mass-point suspect report on demand via `scripts/generate_missing_codes.py`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `missing_codes.classify_dictionary` / `tier_a_meanings` | `lsms_library/missing_codes.py:169,205` | Closed-list Tier-A value-label classification and rule-(b) `decode`/`keep` role verdict | yes (`tests/test_missing_codes.py`) | **reuse** unchanged |
| `missing_codes.dump_tier_a` / `load_tier_a` / `load_decisions` | `lsms_library/missing_codes.py:293,313,371` | Exact `missing_codes_tier_a.yml` and `missing_codes.yml` serializer and strict validators | yes (`tests/test_missing_codes.py`) | **reuse** unchanged |
| `bench/sentinel_audit/signals.py` (`_screen`, `_round_number_aliases`, `_value_stats`) | `bench/sentinel_audit/signals.py:61,115,155` | `[9]+[789]` sentinel vocabulary, float32 aliases, bounded mass-point stats | yes (`tests/test_native_sentinel_audit.py`) | **mirror in package** (`bench/` is not in wheel; mirror `[9]+[789]` + float32 aliases + exact neighbors in `_acquisition_missing_scan.py`) |
| `local_tools._stata_release`, `_is_stata_dta`, `_is_spss`, `_is_sas_xport`, `_parse_dct`, `_detect_dat_layout` | `lsms_library/local_tools.py:1517,1628,1915,1920,1937,2142` | Format sniffers and `.dat`/`.dct` layout detector | yes | **reuse** unchanged |
| `data_access.populate_and_push` | `lsms_library/data_access.py:2492-2585` | Extracts WB release into `Data/`, calls `push_to_cache_batch`, then records `SOURCE.org` | yes (`tests/test_wave_provenance.py`, `test_gh1276_*`, `test_gh1283_*`) | **extend**: call pre-push scan helper between `_acquired_data_files` and `push_to_cache_batch` |
| `data_access.add_wave` | `lsms_library/data_access.py:3099-3395` | Creates wave dir, extracts WB release, optionally pushes, records `SOURCE.org` | yes (`tests/test_wave_provenance.py`, `test_gh650_*`) | **extend**: call pre-push scan helper after extraction and before `if push:` |
| `data_access._acquisition` | `lsms_library/data_access.py:355` | Wraps `add_wave` and `populate_and_push` in `local_tools.allow_intree_sources()` | yes | **reuse** unchanged |
| `paths.data_root` / `paths.countries_root` | `lsms_library/paths.py:37,92` | User data root (`LSMS_DATA_DIR`) and read-only config tree | yes | **reuse** unchanged |
| `scripts/generate_missing_codes.py` | `scripts/generate_missing_codes.py:1-140` | Generates `missing_codes_tier_a.yml` across countries from DVC blobs | yes | **extend** with `--suspects` and `--scan-wave` flags |
| `scripts/backfill_wave_provenance.py::review_path` | `scripts/backfill_wave_provenance.py:891` | Precedent for review artifacts outside `countries_root()`, refusing writes inside config tree | yes | **pattern** copied for `missing_code_review/` |
| `_build_registry._EXCLUDED_MODULES` | `lsms_library/_build_registry.py:92` | Excludes `lsms_library.data_access` and `lsms_library.paths` from build-transform closure | yes (`tests/test_build_transform_hash.py`) | **rely on** (unchanged) |

## §3 Definitions & conventions in force

- **Policy R1–R6**: `.coder/ledger/1983-missing-codes.md` §1, §3, §5.6, §5.8.
- **Tier-A schema**: `missing_codes.SCHEMA = 1`, `missing_codes.load_tier_a` (`lsms_library/missing_codes.py:293`). Every variable entry carries strictly `{role, labels, codes}` with no raw label text.
- **Ranking metric (`§5.8`)**: `candidate_mass_share = (abs(code) * count) / sum(abs(col))` over finite numeric observations.
- **`countries_root()` is read-only at runtime** (`STANDING.md §4`, `CLAUDE.md`): acquisition review artifacts write only under `data_root()/missing_code_review/{country}/{wave}/`, never inside `countries/{C}/_/`.
- **Windows UTF-8 portability** (`tests/test_windows_portability.py`): every text-mode `open`, `read_text`, and `write_text` in `lsms_library/*.py` passes explicit `encoding="utf-8"`.
- **Zero cache-hash movement**: `lsms_library/_build_registry.py:92` excludes `data_access` and `paths`; `local_tools.get_dataframe` and `missing_codes.decode` are fingerprinted and must NOT be modified or import the acquisition scanner.

## §4 Invariants & assumptions

- **Package isolation**: `bench/` is not shipped in the wheel (`pyproject.toml`), so `lsms_library/_acquisition_missing_scan.py` must not import `bench.sentinel_audit`.
- **Zero build-fingerprint reach**: `_acquisition_missing_scan.py` is imported only lazily from `data_access.py` (which is in `_EXCLUDED_MODULES`) and from `scripts/generate_missing_codes.py` / tests. Editing it or `data_access.py` moves 0 `build_transforms_fingerprint`, `Country._table_cache_hash`, and `Wave._input_hash` entries.
- **Non-blocking on malformed/mock files**: existing tests (`tests/test_wave_provenance.py`, `test_gh1276_*`) mock WB zips containing dummy non-Stata bytes (e.g. `b"release-2"`), and real WB zips may include corrupt or unsupported files. Per-file errors must be recorded in `summary.json` (`unreadable_files` / `skipped_files`) and never abort acquisition or corrupt `SOURCE.org` provenance.
- **Privacy**: review artifacts never serialize raw microdata rows, household IDs, or free-text value labels. High-cardinality unique integer columns (`n_nonnull >= 20` and `max_count == 1`) suppress `top_mass_points` so individual numeric IDs are not surfaced.
- **Determinism**: review artifacts contain no timestamps or machine-specific paths inside the YAML/JSON payloads; repeated scans over identical inputs produce byte-identical outputs.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Tier-A dictionary classification & YAML serialization | **reuse** `missing_codes.classify_dictionary` / `dump_tier_a` / `load_tier_a` | Authoritative `#1983` implementation; guarantees exact schema parity |
| Existing country config coverage lookup | **reuse** `missing_codes.load_tier_a` / `load_decisions` | Single source of truth for already-covered Tier-A/B/C codes |
| Format sniffing & `.dat`/`.dct` parsing | **reuse** `local_tools._stata_release`, `_is_stata_dta`, `_is_spss`, `_parse_dct`, `_detect_dat_layout` | Tested format helpers already in package |
| Pre-push scanner module | **new** `lsms_library/_acquisition_missing_scan.py` | Package-resident scanner needed because `bench/` is excluded from wheels and `missing_codes.py` sits in the build-hash closure |
| Acquisition hooks | **extend** `data_access.populate_and_push` and `data_access.add_wave` | Exact pre-push seam identified in `#1983 §5.6` |
| On-demand CLI | **extend** `scripts/generate_missing_codes.py` | Existing maintainer entry point for missing-code tables |

## §6 Open questions for the human

- None. All design choices are settled by GH #1983 rulings R1–R6 and GH #2160.

---
### Phase 3 — verification

- `lsms_library/_acquisition_missing_scan.py` — OK (anchored on §§2, 3, 4, 5): reuses `missing_codes.classify_dictionary` / `dump_tier_a` / `load_tier_a` / `load_decisions` and `local_tools` format/`.dat`+`.dct` helpers; mirrors `[9]+[789]` + float32 aliases self-contained in-package (no `bench/` runtime dependency); writes deterministic, privacy-safe review artifacts strictly outside `countries_root()`; unimported by all build-path modules (`0/8` `build_transforms_fingerprint`, `0/640` `Country._table_cache_hash`, `0/2,767` `Wave._input_hash` diffs).
- `lsms_library/data_access.py::_run_acquisition_missing_code_scan`, `populate_and_push`, `add_wave` — OK (anchored on §§2, 4, 5): runs pre-push inside `@_acquisition` (`allow_intree_sources()`), prints summary naming the review artifact path and counts, never mutates `countries/{C}/_/`, and isolates per-file or review-write errors so provenance is never corrupted.
- `scripts/generate_missing_codes.py` (`--scan-wave`, `--suspects`) — OK (anchored on §§2, 5): exposes the exact same per-field `min`/`max`/`sum`/mass-point suspect scanner on demand over in-tree files or L1 DVC blobs while preserving existing Tier-A generator behavior.
- `tests/test_gh2160_acquisition_missing_code_scan.py` — OK (anchored on §§3, 4): verifies `[9]+[789]` + float32 detection, field stats, mass-share ranking, Tier-A/suspect separation, privacy, multi-format support, pre-push ordering in `populate_and_push` and `add_wave`, CLI modes, and build-fingerprint isolation.
