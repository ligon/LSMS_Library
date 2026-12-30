# Prior-Art Ledger — GH #2075 (EHCVM FIES Answered-Item Coverage)

> Inherits the repo §0 baseline in `.coder/ledger/STANDING.md`, `CLAUDE.md`,
> and `lsms_library/data_info.yml`.

**Search tier used:** ripgrep + git (floor). gitnexus was not invoked.

## §1 Task, restated
Across the 12 EHCVM survey rounds declaring `food_security` (`Benin`,
`Burkina_Faso`, `Mali`, `Niger`, `Senegal` in `2018-19` & `2021-22`, plus
`CotedIvoire` & `Togo` in `2021-22`, where `Burkina_Faso/2021-22` binds both
`Data/Panel/s08a_me_bfa2021.dta` and `Data/Cross_Section/s08a_me_bfa2021.dta`),
each wave's `data_info.yml` maps `s08aq01`..`s08aq08` (`Oui`→`True`,
`Non`→`False`, `Ne sait pas` (98) / `Refus` (99) / blank → `NA`) into the 8
canonical FIES boolean columns (`Worried`, `HealthyDiet`, `FewFoods`,
`SkippedMeal`, `AteLess`, `RanOut`, `Hungry`, `WholeDay`), and each wave's
`mapping.py::food_security` computes `FIES_score` as the count of `True` items
when at least one item has a binary answer, and `<NA>` when all 8 are `NA`.
At `Country._finalize_result`, `dropna(how='all')` removes rows where all 8
items and `FIES_score` are `NA` (61 keyed source rows across the 12 rounds),
leaving 92,490 scored household-rounds (2,771 with `< 8` binary answers;
27,162 zero scores = 26,110 complete 8-`False` + 1,052 partial zeros, of which
235 contain at least one refusal and 17 rest on a single binary answer).

GH #2075 asks us to:
1. Document the partial-score convention clearly;
2. Expose answered-item coverage cleanly via a read-only diagnostic module
   (`lsms_library/_fies_coverage_audit.py`) and read-time `df.attrs['fies_coverage']`
   carried across `Country` and `Feature('food_security')` with **0 cache-hash
   movement** and **0 changes** to served item values, `FIES_score`, columns, or
   dtypes;
3. Report wholly unanswered keyed source rows separately (never assigning
   `FIES_score = 0` when `n_answered == 0`);
4. Verify complete negatives, partial zeros, mixed responses, all-refused, and
   all-unknown controls through `Country` and `Feature`, plus pin the exact
   12-round EHCVM totals on held L1 blobs.

## §2 Existing machinery (this task's area)
Beyond `STANDING.md §2`:

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `food_security` wave post-processors | `lsms_library/countries/{Benin,Burkina_Faso,Mali,Niger,Senegal,CotedIvoire,Togo}/{wave}/_/mapping.py` | Coerce 8 FIES items to nullable `boolean`; compute `FIES_score` (`Int64`, `<NA>` iff all 8 items are `NA`) | `tests/test_gh2074_fies_wave.py`, `tests/test_gh2077_fies_wave.py` | reuse unchanged (0 cache hashes) |
| `Country._finalize_result` | `lsms_library/country.py:6385-6850` | Post-read pipeline (excluded from build hashes in `_build_registry._EXCLUDED_CALLABLES`); runs `dropna(how='all')` at line 6620, scopes wave audits via `_READ_AUDIT_WAVES` at line 6808 | integration + `test_build_transform_hash.py` | extend (read-time `df.attrs['fies_coverage']` only) |
| `Feature._ATTRS_CARRIERS` | `lsms_library/feature.py:180-325` | Captures per-country `df.attrs` before `pd.concat` and re-attaches via module `merge_attrs` | `tests/test_feature_attrs_carriers.py` | extend (add `fies_coverage` carrier) |
| `missing_codes.load_tier_a` / `country_specs` | `lsms_library/missing_codes.py:259,532` | Reads generated `countries/{C}/_/missing_codes_tier_a.yml` (`s08aq01..08`: `{98: unknown, 99: refusal}`, `role: keep`) | `tests/test_gh1983_*.py` | reuse for refusal vs unknown code lookup |
| `local_tools.get_dataframe` | `lsms_library/local_tools.py:2850` | Sanctioned L1/local/DVC reader (`convert_categoricals=False, missing_codes=False` for raw code audit) | core reader tests | reuse |
| `unknown_age_audit.merge_attrs` / `farm_participation.merge_attrs` | `lsms_library/unknown_age_audit.py:195`, `lsms_library/farm_participation.py` | Pattern for `{country: {wave: counts}}` read-time attrs carrier | `tests/test_feature_attrs_carriers.py` | reuse pattern |
| `_niger_diagnostics.py` | `lsms_library/_niger_diagnostics.py` | Pattern for opt-in read-only source-backed audit module | `tests/test_niger_*.py` | reuse pattern for `_fies_coverage_audit.py` |

## §3 Definitions & conventions in force
- Canonical schema (`STANDING.md §3`, `lsms_library/data_info.yml`): `food_security`
  declares index `(t, i)` (plus `v` joined from `sample()` at read time) and 9
  columns: 8 nullable booleans (`Worried`, `HealthyDiet`, `FewFoods`,
  `SkippedMeal`, `AteLess`, `RanOut`, `Hungry`, `WholeDay`) + `FIES_score` (`Int64`).
- Partial-score convention: `FIES_score` counts affirmative (`True`) items among
  answered binary items when `n_answered >= 1`; `FIES_score` is `<NA>` when
  `n_answered == 0`. Thus a zero score (`FIES_score == 0`) means zero affirmative
  answers among the items actually answered — either a *complete zero* (8 explicit
  `False`) or a *partial zero* (`1..7` explicit `False` and `1..7` missing from
  refusal/don't-know/blank).
- Per-country `CONTENTS.org` records already present:
  - `lsms_library/countries/Benin/_/CONTENTS.org:540-547` (68/64 refusals, 16,044 keyed -> 16 dropped -> 16,028 served, 142 of 2,616 zeros from incomplete forms; panel crosswalk GH #1705 at `:1428-1437`, `:1580`).
  - `lsms_library/countries/Burkina_Faso/_/CONTENTS.org:847-854` (2021-22 Panel + Cross_Section `CS_` GH #1276 at `:562,941-945`; 4 excluded 2021-22 forms = 3 panel + 1 CS all-99; 41 panel & 55 CS refusals; 1 excluded 2018-19 form all-blank).
  - `lsms_library/countries/Mali/_/CONTENTS.org:854-861` (100/415 refusals, 473/539 unknowns, 6 dropped per round, 211/2,892 partial zeros in 2021-22 incl. 103 with refusal).
  - `lsms_library/countries/Niger/_/CONTENTS.org:624-631` (46/56 refusals, 3 dropped per EHCVM round, 31/1,718 and 73/1,879 partial zeros; 2014-15 is ECVMA2, outside the 12 EHCVM rounds).
  - `lsms_library/countries/Senegal/_/CONTENTS.org:43-50` (47/114 refusals; 2018-19 all 7,156 answered; 2021-22 11 dropped = 5 all-refused + 5 all-unknown + 1 all-blank; 79/2,686 partial zeros).
  - `lsms_library/countries/CotedIvoire/_/CONTENTS.org:881-889,1442` (2021-22 has 195 unknowns at 98, 83 refusals at 99, 728 unkeyed empty rows dropped before scoring, 4 keyed unanswered forms dropped -> 12,961 served).
  - `lsms_library/countries/Togo/_/CONTENTS.org:492-500` (2021-22: 29 refusals all on `WholeDay`, 6,455 served, 7 keyed unanswered forms dropped).

## §4 Invariants & assumptions
Per `STANDING.md §4`, plus:
- **No mutation of served data**: never change any served value of the 8 FIES
  booleans or `FIES_score`, never add columns to `Country.food_security()` or
  `Feature('food_security')()`, and never assign `FIES_score = 0` to a household
  with `0` binary answers.
- **Zero cache-hash movement**: `_finalize_result` is in
  `_build_registry._EXCLUDED_CALLABLES`, `CONTENTS.org` is in
  `country._ORG_HASH_SKIP`, and `_fies_coverage_audit.py` is read-only / not
  imported by any build-path script or `@build_transform`.
- **Pre-finalize parquet invariant**: `var/food_security.parquet` stores the
  pre-`dropna(how='all')` wave concatenation (verified on Benin: 16,044 cached
  rows including 16 all-NA rows -> 16,028 served after `_finalize_result`).
  Therefore capturing all-NA dropped counts in `_finalize_result` works identically
  on both cold and warm reads.
- **Wave scoping**: `Country.food_security(waves=[...])` restricts `df.attrs['fies_coverage']`
  to the requested waves (using `_READ_AUDIT_WAVES`), never leaking counts from
  unrequested waves stored in a wider L2-country parquet.
- **No public data-method kwarg added**: `scripts/api_surface_audit.py --strict`
  stays green without expanding `Country.__getattr__` kwargs.
- **Conflict avoidance**: do not edit `Mali/_/CONTENTS.org`, `Niger/_/CONTENTS.org`,
  `Senegal/_/CONTENTS.org`, or `CotedIvoire/_/CONTENTS.org` in git.
- **Pandas 3.0**: no `inplace=`, nullable `Int64`/`boolean`/`string` dtypes.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| 8 FIES booleans & `FIES_score` | reuse | Already computed identically in all 12 EHCVM wave `mapping.py` hooks; GH #2075 forbids changing served values |
| Raw Section 8A reader | reuse (`local_tools.get_dataframe`) | Sanctioned IO (`STANDING.md §4`), supports `convert_categoricals=False, missing_codes=False` |
| Refusal vs unknown code classification | reuse (`missing_codes.load_tier_a`) | Generated `missing_codes_tier_a.yml` already classifies `s08aq01..08` codes (`98: unknown`, `99: refusal`) per country/file |
| Read-time `df.attrs['fies_coverage']` + `Feature` carry | extend (`_finalize_result`, `_ATTRS_CARRIERS`) | Follows `unknown_age_audit` / `farm_participation` carrier pattern with 0 cache-hash movement and 0 schema changes |
| Opt-in coverage annotation & EHCVM audit | new (`lsms_library/_fies_coverage_audit.py`) | No existing FIES answered-item coverage diagnostic exists; mirrors `_niger_diagnostics.py` / `unknown_age_audit.py` |

## §6 Open questions for the human
- None blocking. `CotedIvoire/2018-19` and `Togo/2018` are outside the 12-round
  scope of GH #2075 (and not projected in this worker's L1 cache), though
  `annotate_fies_coverage` and `df.attrs['fies_coverage']` work generically on
  all FIES waves and countries.

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_fies_coverage_audit.py::annotate_fies_coverage` — OK (anchored on §3, §4, §5): pure copy-only helper exposing `fies_answered_count`, `fies_missing_count`, `fies_is_partial`, and `fies_zero_kind` without mutating served item booleans or `FIES_score` and never assigning `0` when `answered == 0`.
- `lsms_library/_fies_coverage_audit.py::audit_ehcvm_fies_coverage` / `audit_fies_raw_frame` — OK (anchored on §2, §4, §5): reuses `local_tools.get_dataframe` (`convert_categoricals=False, missing_codes=False`) and `missing_codes.load_tier_a`; pins all 12 EHCVM round totals (`92,490` scored, `2,771` partial, `27,162` zeros = `26,110` complete + `1,052` partial incl. `235` with refusal and `17` single-answer zeros, `61` wholly unanswered incl. `22` all-refused) and cross-checks `Wave.food_security()`.
- `lsms_library/country.py::Country._finalize_result` (`count_unanswered_by_wave`, `attach_fies_coverage`) — OK (anchored on §2, §4): read-path only (`_finalize_result` in `_EXCLUDED_CALLABLES`), attaches wave-scoped `df.attrs['fies_coverage']` with 0 cache-hash movement (verified against baseline across 5 btf, 204 country-table, and 691 wave hashes).
- `lsms_library/feature.py::_ATTRS_CARRIERS` (`fies_coverage` carrier) — OK (anchored on §2, §5): delegates to `_fies_coverage_audit.merge_attrs`, pinned in `tests/test_feature_attrs_carriers.py`.
- `lsms_library/__init__.py::fies_item_coverage` — OK (anchored on §4): public alias for `annotate_fies_coverage`, verified free of submodule shadowing (`tests/test_module_shadowing.py`) and compliant with `scripts/api_surface_audit.py --strict`.
- `lsms_library/countries/{Benin,Burkina_Faso}/_/CONTENTS.org` — OK (anchored on §3, §4): documents partial-score convention and diagnostic entry points (`CONTENTS.org` in `_ORG_HASH_SKIP`, 0 hashes moved); conflict-protected countries (`Mali`, `Niger`, `Senegal`, `CotedIvoire`) left untouched in git and documented in evidence `contents_addition.org`.
