# Prior-Art Ledger — GH #1101 (`1101-ghanalss-glss34-code6-kinship`)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Scope: pre-ruling diagnostic and `labels={'Relationship': 'Comparable'}` interaction
> audit of `GhanaLSS` GLSS3 (`1991-92`) and GLSS4 (`1998-99`) relationship code `6`
> (`Relative of head or head's spouse`, `1,211 + 1,766 = 2,977` people), plus full
> 7-wave questionnaire, manual, `.dta`/`.DCT` label, `#797` finalize-order, and
> cache-hash-cost audit across GLSS1–GLSS7.

**Search tier used:** ripgrep + git floor (headless Savio compute worker; gitnexus not invoked).

## §1 Task, restated
Audit `Country('GhanaLSS').household_roster()` (default `Preferred Label`) and
`Country('GhanaLSS').household_roster(labels={'Relationship': 'Comparable'})`
(plus the scalar-`labels='Comparable'` routing distinction in `_split_labels_arg`)
across all seven waves (`1987-88`, `1988-89`, `1991-92`, `1998-99`, `2005-06`,
`2012-13`, `2016-17`; `246,594` person rows) against the held raw roster files
(`Y01A.DAT`/`Y01A.DCT`, `S1.DTA`, `SEC1.DTA`, `parta/sec1.dta`, `PARTA/SEC1.dta`,
`g7sec1.dta`), wave/country `categorical_mapping.org`, `categorical_mapping/kinship.yml`,
and held questionnaires, interviewer manuals, and Data User Guide.

Do **not** edit `CONTENTS.org`, `categorical_mapping.org`, or `kinship.yml` in git
(`0` cache hashes moved; maintainer policy ruling and conflict avoidance with concurrent
`GhanaLSS` work). Ship an unimported read-only diagnostic module
(`lsms_library/_ghanalss_glss34_code6_kinship_audit.py`) and offline + held-data test
suite (`tests/test_gh1101_ghanalss_glss34_code6_kinship.py`).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_categorical_key_column` | `lsms_library/country.py:1648` | Single key-column resolver for categorical tables (`idxvars` -> `#+key:` -> first non-reserved column excluding target) | yes (`tests/test_label_selection.py`) | reuse |
| `_split_labels_arg` | `lsms_library/country.py` | Splits `labels=` into `(j_labels, mapping_labels)`: scalar `str` targets `j` only; `dict` targets mapped columns/levels | yes (`tests/test_label_selection.py`) | reuse |
| `Country._apply_categorical_mappings` | `lsms_library/country.py:5874` | Auto-applies country `#+name: relationship` (`Original Label -> Preferred Label` or `Comparable Label`) at read time | yes (`tests/test_finalize_order_797.py`, `tests/test_label_selection.py`) | reuse |
| `Country._finalize_result` | `lsms_library/country.py:6385` | Post-read finalize pipeline; runs `_apply_categorical_mappings` BEFORE `_expand_kinship` (GH `#797`) | yes (`tests/test_finalize_order_797.py`) | reuse (verify contract) |
| `_load_kinship_map` / `_expand_kinship` | `lsms_library/country.py:13617` / `13629` | Expands `Relationship -> (Generation, Distance, Affinity)` via `categorical_mapping/kinship.yml` (`.strip().title()` then raw); includes `#1102` wave-scoped residual hook | yes (`tests/test_kinship_affinity_conflation.py`, `tests/test_kinship_yml_hygiene.py`) | reuse |
| `kinship.yml` | `lsms_library/categorical_mapping/kinship.yml:133,255` | Maps `Other Relative: [null, null, consanguineal]` and ALREADY maps `Other Relative Of Head Or Spouse: [null, null, null]` | yes (`tests/test_kinship_affinity_conflation.py`, `tests/test_kinship_yml_hygiene.py`) | reuse (unchanged) |
| `GhanaLSS/_/categorical_mapping.org` | `lsms_library/countries/GhanaLSS/_/categorical_mapping.org:20-165` | Declares `relationship_glss1` (14 codes for GLSS1/2) and country `#+name: relationship` (`Original Label \| Preferred Label \| Comparable Label`) | yes | read-only (unchanged) |
| `1991-92/_/categorical_mapping.org` & `1998-99/_/categorical_mapping.org` | `lsms_library/countries/GhanaLSS/{1991-92,1998-99}/_/categorical_mapping.org` | Wave-level 9-code `#+name: relationship` tables decoding code `6` (`Relative of head or head's spouse`) to `Other relative` | yes | read-only (unchanged) |
| `Country._table_cache_hash` / `Wave._input_hash` | `lsms_library/country.py:2572,7176` | Hashes all `*.org` (except `CONTENTS.org`) in wave `_/` and country `_/` into build fingerprints; excludes read-path `kinship.yml` and `_finalize_result` | yes | reuse |
| `_ghanalss_glss34_code6_kinship_audit.py` | `lsms_library/_ghanalss_glss34_code6_kinship_audit.py` | Unimported read-only 7-wave diagnostic & `#797` `Preferred`/`Comparable` simulation module | new (`tests/test_gh1101_ghanalss_glss34_code6_kinship.py`) | new (diagnostic-only) |

## §3 Definitions & conventions in force
- **Kinship ontology & null-component ruling (GH `#698`, 2026-09-07 & 2026-10-18)**: `lsms_library/categorical_mapping/kinship.yml:40-72` and `tests/test_kinship_affinity_conflation.py` — `"Other relative"`-class blood-only labels map to `[null, null, consanguineal]`; `"relative of head OR SPOUSE"` labels map to `[null, null, null]` because blood and marriage are conflated so `Affinity` is undetermined too; `"X of head or spouse"` / `"X or X-in-law"` with determinate `(G, D)` map to `[G, D, null]`.
- **Finalize ordering (GH `#797`)**: `lsms_library/country.py:6531-6554` and `tests/test_finalize_order_797.py` — `_apply_categorical_mappings` runs BEFORE `_expand_kinship`, so `_expand_kinship` expands the selected `Preferred Label` (default) or `Comparable Label` (`labels={'Relationship': 'Comparable'}`).
- **`labels=` dispatch (GH `#682`)**: `lsms_library/country.py` (`_split_labels_arg`) — bare string `labels='Comparable'` targets index level `j` only (a silent no-op on `household_roster`, which has no `j` level); `labels={'Relationship': 'Comparable'}` selects `Comparable Label` on `Relationship`.
- **Ghana shared 15-label vocabulary & 8-label `Comparable` vocabulary**: `lsms_library/countries/GhanaLSS/_/CONTENTS.org:3435-3630` and `GhanaLSS/_/categorical_mapping.org:55-165` (shared with `GhanaSPS`).
- **Sanctioned IO & key-column resolution**: `STANDING.md §4` (`Country`, `get_dataframe`, `countries_root`, `df_from_orgfile`, `_categorical_key_column`; never `pyreadstat`, `pd.read_stata`, or positional key-column picks).

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned IO, pandas 3.0 compliance, no `dvc` CLI, no network calls, `encoding="utf-8"` on text IO).
- **Zero-mutation / zero-hash-movement invariant**: `_ghanalss_glss34_code6_kinship_audit.py` is NOT imported by `lsms_library/__init__.py`, `country.py`, `transformations.py`, or any `GhanaLSS` runtime script/hook, and is unreachable from `_build_registry._BUILD_TRANSFORMS` closures; all 22 `GhanaLSS` table cache hashes remain unchanged.
- **No editing of shared config files**: `GhanaLSS/_/CONTENTS.org`, `categorical_mapping.org` (country or wave), and `kinship.yml` are untouched in git.
- **Cache-hash blast radius of candidate fixes**:
  - Editing `1991-92/_/categorical_mapping.org` and `1998-99/_/categorical_mapping.org` invalidates `Wave._input_hash` (`country.py:2572`) for both waves and moves `Country._table_cache_hash` for all 22 `GhanaLSS` tables (every table has `1991-92` and `1998-99` wave hashes).
  - Editing `GhanaLSS/_/categorical_mapping.org` invalidates `corg:categorical_mapping.org` (`country.py:7176`) across all 22 `GhanaLSS` tables.
  - Editing `lsms_library/categorical_mapping/kinship.yml` or read-path `_expand_kinship` moves `0` cache hashes (`_finalize_result` is excluded from `_BUILD_TRANSFORMS`).
- **No hardcoded 64-char hex cache digests or real household IDs** in tracked files.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Served `GhanaLSS.household_roster()` (`Preferred` & `Comparable`) | reuse | Read-only through `Country('GhanaLSS')`; exact post-`#797` behavior |
| Categorical key resolution & kinship lookup (`_categorical_key_column`, `_load_kinship_map`, `_expand_kinship`, `_split_labels_arg`) | reuse | Single source of truth in `lsms_library.country`; avoids drifting from framework lookup semantics |
| Raw wave source reads & org-table parsing (`get_dataframe`, `df_from_orgfile`, `countries_root`) | reuse | Sanctioned IO per `STANDING.md §4` |
| 7-wave code/wording audit & `#797` `Preferred`/`Comparable` counterfactual simulator (`_ghanalss_glss34_code6_kinship_audit.py`) | new | No existing module audits GLSS1–7 relationship wording/manuals or simulates `#1101` `Preferred` vs `Comparable` kinship interactions and cache-hash costs |

## §6 Open questions for the human (maintainer rulings needed for `#1101`)
1. **`Preferred` scope across waves**:
   - **GLSS3/4 only (`2,977` people)**: Decode code `6` (`1,211` in `1991-92`, `1,766` in `1998-99`) to `"Other relative of head or spouse"` (reusing existing `kinship.yml` key `"Other Relative Of Head Or Spouse": [null, null, null]`, 0 `kinship.yml` edits) or `"Other relative (head or spouse)"` (adding 1 key to `kinship.yml`).
   - **Include GLSS1/2 code `11` (`+1,245` -> `4,222` people)?** Held questionnaires `GHA_1987_GLSS_Questionnaire_EN.pdf` and `GHA_1988_GLSS_Household_Questionnaire_EN.pdf` (block `1A2`, printed p. 28 / PDF p. 39) ALSO print code `11` verbatim as `OTHER RELATIVE OF HEAD OR OF HIS/HER SPOUSE` (`560` in `1987-88`, `685` in `1988-89`), even though GLSS1/2 separate in-laws at codes 8–10.
   - **Include GLSS5/6/7 code `7` (`+9,636` -> `13,858` people)?** GLSS5/6/7 print code `07` as `Other relative` (no "or spouse" in the printed label), BUT have no `Sibling-in-law` code AND both `GLSS6 INTERVIEWERS MANUAL.pdf` (p. 30 / printed p. 25) and `GLSS7 Final Manual.docx` (Q3) explicitly instruct interviewers to code the wife's brother (head's brother-in-law) as `OTHER RELATIVE`.
2. **`Comparable` interaction (`#797` snap-back)**:
   - Under `#797` (`_apply_categorical_mappings` before `_expand_kinship`), mapping GLSS3/4's new Preferred label back to `Comparable Label = 'Other relative'` causes `_expand_kinship` to **re-expand** those `2,977` rows back to `Affinity = 'consanguineal'` (alongside `830` `Child-in-law` and `84` `Sibling-in-law` affinal rows already folded into `Comparable` `'Other relative'`).
   - Should `Comparable Label` for the coarse relative bucket across all 7 waves (`16,060` people) become `"Other relative of head or spouse"` (`[null, null, null]`), keeping all 7 waves balanced AND honest about mixed affinity?
3. **Implementation route vs cache-hash cost**:
   - Wave + country `categorical_mapping.org` edits make the served `Relationship` label explicit and transparent, at the cost of moving all 22 `GhanaLSS` table cache hashes (one full GhanaLSS rebuild).
   - A read-path wave-scoped override in `_expand_kinship` (the `#1102` pattern) costs `0` cache hashes but leaves `Relationship == 'Other relative'` unchanged in GLSS3/4 (and does not change the label string).
4. **Companion GLSS5–7 code `5` (`Parent/Parent-in-law`, `2,457` people)**: Already noted in `kinship.yml:685-691` as a separate Ghana vocabulary decision (`[1, 0, null]` vs `[1, 0, consanguineal]`; plus `30` GLSS1/2 `Parent-in-law` folded into `Parent` in `Comparable`). Keep tracked separately from `#1101`.

---
### Phase 3 — verification (fill at task end)
Anchored check against §1–§5 (all checks verified offline and against held 7-wave `GhanaLSS` L1 blobs):

- `build_relationship_replace_dict` (`lsms_library/_ghanalss_glss34_code6_kinship_audit.py`) — `OK (anchored on §2/§3/§5)`: delegates key-column selection to `lsms_library.country._categorical_key_column` (honors `#+key:` and target exclusion; no positional column pick).
- `expand_kinship_with_overrides` / `simulate_finalize_kinship` (`lsms_library/_ghanalss_glss34_code6_kinship_audit.py`) — `OK (anchored on §2/§3/§5)`: reuses `_split_labels_arg`, `_load_kinship_map`, and `_expand_kinship`; matches post-`#797` `Country._finalize_result` order (`_apply_categorical_mappings` BEFORE `_expand_kinship`) and reproduces served `GhanaLSS` `Preferred` and `Comparable` counts cell-for-cell across all 7 waves (`246,594` rows).
- `build_scenario_inputs` / `simulate_policy_scenarios` / `audit_comparable_affinity_reclassifications` (`lsms_library/_ghanalss_glss34_code6_kinship_audit.py`) — `OK (anchored on §1/§3/§5)`: pure DataFrame counterfactuals quantifying Baseline, Option A (`#797` Comparable snap-back), Option B (honest Comparable), Option C (GLSS1–4 printed head-or-spouse), and Option D (all 7 waves' `Other relative`).
- `audit_raw_wave_relationship_codes` / `load_pre_finalize_roster_from_sources` / `audit_cache_hash_cost` / `audit_ghanalss_glss34_code6_kinship` (`lsms_library/_ghanalss_glss34_code6_kinship_audit.py`) — `OK (anchored on §4/§5)`: sanctioned IO only (`Country`, `get_dataframe`, `df_from_orgfile`, `countries_root`); zero mutations; unimported by runtime/build code; zero `_BUILD_TRANSFORMS` closure coupling; all 22 `GhanaLSS` cache hashes unchanged and deterministic.
- `tests/test_gh1101_ghanalss_glss34_code6_kinship.py` — `OK (anchored on §4)`: 12 offline unit/AST/closure/hash tests + 1 `@pytest.mark.requires_s3` held 7-wave integration test; zero undeclared skips, zero hardcoded 64-char hex digests, zero real household IDs.
