# Prior-Art Ledger — #702 (Afghanistan deliberately unstarted `_/` state & reachability guard)

> Per-task ledger (copied from `.coder/ledger/TEMPLATE.md`). Inherits the repo
> §0 baseline in `STANDING.md` — cites `STANDING.md`, `CLAUDE.md`, and
> `lsms_library/data_info.yml` rather than re-copying.

**Search tier used:** ripgrep + git floor.

## §1 Task, restated
GH #702 reports that `lsms_library/countries/Afghanistan/_/` contains country-level
files (`CONTENTS.org`, `population.yml`, `Makefile`, `afghanistan.py`) alongside
two DVC-tracked survey wave directories (`2016-17/` ALCS and `2020/` IE&LFS), yet
has no country-level `_/data_scheme.yml` and no wave-level `*/_/data_info.yml`
extraction specs. Because `catalog.countries()` and `Country()` require
`_/data_scheme.yml`, `Afghanistan` is excluded from registered countries and
reported as `unconfigured` by `coverage_matrix.unconfigured_countries()`. Without
an explicit status record, the pre-`lsms_library` `afghanistan.py` stub and
`Makefile` read as abandoned work. This task documents `Afghanistan` as
deliberately unstarted in `lsms_library/countries/Afghanistan/_/CONTENTS.org`
(preserving all existing universe/population documentation and inventorying `_/`
files and `.dvc` sidecars) and adds a corpus-wide structural guard test in
`tests/test_gh702_afghanistan_unstarted_config.py`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `countries_root` | `lsms_library/paths.py:39` | Resolves country config tree honoring `LSMS_COUNTRIES_ROOT` | yes | reuse |
| `load_yaml` / `SchemeLoader` | `lsms_library/yaml_utils.py:12` | SafeLoader supporting `!make` tags in `data_scheme.yml` | yes | reuse |
| `_is_registered` / `_has_data_scheme` / `countries` | `lsms_library/catalog.py:64-99` | Admits only country dirs carrying `_/data_scheme.yml` | `tests/test_catalog.py` | reuse |
| `unconfigured_countries` | `lsms_library/coverage_matrix.py:395` | Enumerates country dirs with `*/Data/` and no `_/data_scheme.yml` | `tests/test_coverage_matrix.py` | reuse |
| `TestCountryConfigIsReachable` | `tests/test_schema_consistency.py:222` | Guards against misfiled `_/data_info.yml` (GH #684 / PR #691) and empty `Data Scheme:` | `tests/test_schema_consistency.py` | extend (companion guard test) |
| `Afghanistan/_/CONTENTS.org` | `lsms_library/countries/Afghanistan/_/CONTENTS.org:1` | Sampling universe/population record for 2016-17 ALCS and 2020 IE&LFS (GH #601/#603/#1983) | manual / evidence | extend |
| `Afghanistan/_/population.yml` | `lsms_library/countries/Afghanistan/_/population.yml:1` | Generated population record with `status: inert` for both waves | `tests/test_population.py` | reuse (cite only) |
| `Afghanistan/_/afghanistan.py` & `Makefile` | `lsms_library/countries/Afghanistan/_/afghanistan.py:1`, `Makefile:1` | Legacy pre-`lsms_library` `ligonlibrary` stub and Panama-template Makefile | no | cite as legacy scaffolding |

## §3 Definitions & conventions in force
- **Registered country predicate**: a non-hidden directory directly under
  `countries_root()` carrying `_/data_scheme.yml` (`lsms_library/catalog.py:64-78`,
  GH #915). Absence of `_/data_scheme.yml` causes `Country(name)` to raise
  `UnregisteredCountryError` unless `allow_unregistered=True`.
- **Unconfigured country**: a non-hidden directory directly under `countries_root()`
  lacking `_/data_scheme.yml` that has at least one wave subdir containing `Data/`
  (`lsms_library/coverage_matrix.py:395-426`).
- **Country-level vs wave-level YAML**: `_/data_scheme.yml` is the country-level
  table registry; `{wave}/_/data_info.yml` is the wave-level extraction spec
  (`tests/test_schema_consistency.py:222-273`, GH #684).
- **ASCII prose rule in `Afghanistan/_/CONTENTS.org`**: all prose outside verbatim
  `#+begin_quote` blocks is ASCII (`lsms_library/countries/Afghanistan/_/CONTENTS.org:6-11`).
- **Repo-wide schema & IO definitions**: per `STANDING.md §3` and `lsms_library/data_info.yml`.

## §4 Invariants & assumptions
- Per `STANDING.md §4`: resolve config paths via `countries_root()`; remain
  strictly source-free (no raw `.dta`/`.pdf` reads, no DVC CLI); pass
  `encoding="utf-8"` on all text reads.
- Every non-hidden country directory under `countries_root()` that has a `_/`
  subdirectory must **either** declare a reachable `_/data_scheme.yml` with a
  non-empty `Data Scheme:` mapping **or** belong to an explicit documented-unstarted
  allowlist (`{"Afghanistan"}`) whose `_/CONTENTS.org` explicitly records the
  deliberately unstarted status (`deliberately unstarted` and `#702`) and which
  appears in `coverage_matrix.unconfigured_countries()`.
- No country directory may carry a misfiled country-level `_/data_info.yml`
  without `_/data_scheme.yml`, and no allowlisted unstarted country may carry
  orphaned wave-level `*/_/data_info.yml` configs.
- Editing `Afghanistan/_/CONTENTS.org` must cause zero changes to
  `Country._table_cache_hash` or `Wave._input_hash` across all configured countries.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Country root lookup | reuse | `lsms_library.paths.countries_root` honors `LSMS_COUNTRIES_ROOT` (§2, `STANDING.md §4`) |
| YAML parsing of `data_scheme.yml` | reuse | `lsms_library.yaml_utils.load_yaml` handles `!make` tags (§2) |
| Unconfigured country enumeration | reuse | `lsms_library.coverage_matrix.unconfigured_countries` is the canonical coverage-matrix source (§2) |
| Registered country check | reuse | `lsms_library.catalog.countries` and `Country()` / `UnregisteredCountryError` (§2, §3) |
| Unstarted-`_/` corpus reachability guard | new (`tests/test_gh702_afghanistan_unstarted_config.py`) | Complements `TestCountryConfigIsReachable` (which only checks misfiled `_/data_info.yml` and empty `Data Scheme:`, not countries with `_/` and no `data_scheme.yml` at all) |

## §6 Open questions for the human
- None blocking #702. Future wiring of `Afghanistan` (`2016-17` ALCS and `2020`
  IE&LFS) will need raw microdata/questionnaire inspection via `add-wave` and
  `add-feature`, at which point `Afghanistan` should be removed from the
  documented-unstarted allowlist in `tests/test_gh702_afghanistan_unstarted_config.py`
  and the legacy `afghanistan.py` / `Makefile` stubs retired or replaced.

---
### Phase 3 — verification (fill at task end)
- `lsms_library/countries/Afghanistan/_/CONTENTS.org` (`* Configuration status: deliberately unstarted (GH #702)`) — `OK (anchored on §3, §4)`: documents deliberately unstarted status, explains all four files in `Afghanistan/_/`, inventories all 39 `.dvc` sidecars across `2016-17/` and `2020/`, preserves existing universe/population documentation intact, and keeps all non-quote prose pure ASCII.
- `tests/test_gh702_afghanistan_unstarted_config.py` (`DOCUMENTED_UNSTARTED_COUNTRIES`, `_audit_country_underscore_dirs`, `TestCorpusUnderscoreReachability`, `TestUnderscoreReachabilityGuardSynthetic`) — `OK (anchored on §2, §3, §4, §5)`: reuses `countries_root`, `load_yaml`, `unconfigured_countries`, `catalog.countries`, and `UnregisteredCountryError`; pins corpus-wide `_/` reachability and Afghanistan's unstarted invariants without hardcoded hashes or undeclared skips.
- Verification: `pytest -n 4 --dist=loadfile` passed 567 tests across GH #702 + schema/coverage/catalog/population suites (8/8 passed, 0 skipped in `test_gh702_afghanistan_unstarted_config.py`); `Country._table_cache_hash` (640 entries) and `Wave._input_hash` (2,996 entries) had 0 diffs across all configured countries; `scripts/api_surface_audit.py --strict` exited 0; zero in-tree `.parquet` files.

## §7 Review of the opt-in route

The catalog and coverage predicates depend on the scheme file. They
do not measure whether every wave can be built. The explicit unregistered
object in the test reaches `Country.waves`, which loads the country module
through `_exec_declared_source_module` to look for wave declarations.
The package declares the stub's `ligonlibrary` dependency. No survey
table is registered by that import. At first registration revisit the
allowlist, the absence assertions and the documentation together.
