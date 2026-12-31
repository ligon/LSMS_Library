# Prior-Art Ledger — #1102 non-ISA kinship conflations & bare-`Other` census

> Living, git-tracked snapshot of the machinery, definitions, and conventions
> that bear on the GH #1102 non-ISA kinship residual audit (`Timor-Leste`,
> `Cambodia`, `Guyana`, `Azerbaijan`, `Kosovo`) and the corpus-wide
> `kinship.yml` bare-`Other` blast-radius census. Inherits `STANDING.md §0`
> and builds directly on `.coder/ledger/1102-two-wave-kinship.md` (which
> covered the 2026-11-27 Malawi 2004-05 / Uganda 2005-06 scoped ruling).

**Search tier used:** ripgrep + git + Python AST (floor). GitNexus not invoked.

---

## §1 Task, restated

Audit the four non-ISA kinship residual groups carried over from GH #698 into
GH #1102 — `Timor-Leste` (`2001` `other`, `2007-08` `Adopted/stepchild` and
`Other`), `Cambodia` (`2019-20` `Adopted child/Foster child`), `Guyana` (`1992`
`Servant/Employee/Other non-relative`), and `Azerbaijan` (`1995` `Other`) +
`Kosovo` (`2000` `Other`) — on held L1 `.dta` files and served
`Country(c).household_roster()` tables, and measure the corpus-wide blast
radius across all configured countries of editing the shared `Other:` default
in `lsms_library/categorical_mapping/kinship.yml` versus extending the
wave-scoped read-time rule in `country._expand_kinship`. Diagnostic-and-test
only: zero framework, config, `kinship.yml`, or `CONTENTS.org` mutations and
zero cache-hash movements. This revision requires #2757 (#1103).
Compare the current Kosovo roster against questionnaire codes and keep
the pre-#1103 impact separate.

---

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `_load_kinship_map` | `lsms_library/country.py` | Loads `categorical_mapping/kinship.yml` into `{label: (G, D, A)}` | `tests/test_kinship_yml_hygiene.py`, `tests/test_kinship_affinity_conflation.py` | reuse |
| `_expand_kinship` | `lsms_library/country.py` | Read-time Kroeber expansion `Relationship -> (Generation, Distance, Affinity)`, including the PR #1891 (`12bcd0508`) wave-scoped override for Malawi `2004-05` (`Other`) and Uganda `2005-06` (`other`) | `tests/test_kinship_scoped_other.py`, `tests/test_kinship_other_relative.py` | reuse (read-only) |
| `Country._finalize_result` | `lsms_library/country.py` | Post-read pipeline: categorical mapping -> `_expand_kinship` -> canonical spellings -> dtype coercion -> `v`-join; excluded from build fingerprints via `_build_registry._EXCLUDED_CALLABLES` | `tests/test_finalize_order_797.py` | reuse (read-only) |
| `_categorical_key_column` | `lsms_library/country.py` | Resolves the key column of any `categorical_mapping.org` table (`#+key:` else first non-reserved column) | `tests/test_schema_consistency.py` | reuse |
| `Wave._input_hash` / `Country._table_cache_hash` | `lsms_library/country.py` | Build-input content hashes (deliberately exclude `_finalize_result`, `_expand_kinship`, and `kinship.yml`) | `tests/test_build_transform_hash.py` | reuse |
| `roster_to_characteristics` | `lsms_library/transformations.py` | Derives `household_characteristics` from `Sex`, `Age`, and residence only (independent of kinship tuples) | `tests/test_kinship_affinity_conflation.py`, country roster suites | reuse |
| `get_dataframe` / `countries_root` | `lsms_library/local_tools.py` | Sanctioned L1 reader and `LSMS_COUNTRIES_ROOT`-aware config root | `STANDING.md §2` | reuse |
| `format_id` and per-person roster comparison | `lsms_library/local_tools.py`, `tests/test_gh1103_kosovo_2000_kinship.py` | Match Kosovo's household and member keys before comparing the delivered relationship and its three components | reuse |
| `_nonisa_kinship_conflations_audit` | `lsms_library/_nonisa_kinship_conflations_audit.py` | Unimported read-only diagnostic module: static corpus-wide bare-`Other` census, cache-hash blast-radius analysis, and cached held-data audits + counterfactual simulations for the 5 non-ISA countries | `tests/test_gh1102_nonisa_kinship_conflations.py` | new (read-only diagnostic) |

---

## §3 Definitions & conventions in force

- **Kinship decomposition** (`STANDING.md §3`, `lsms_library/data_info.yml`,
  `lsms_library/categorical_mapping/kinship.yml` header): `(Generation, Distance, Affinity)`
  where `Generation` (`Int64`), `Distance` (`Int64`), and `Affinity` (`string` in
  `{consanguineal, affinal, step, foster, unrelated, guest, servant}`).
- **Null-component rule** (`kinship.yml` header, GH #698 / #797, ruled 2026-09-07
  and extended 2026-10-18): any component the survey instrument does not determine
  is `null` (`pd.NA`), while keeping the key matched so no unknown-label warning
  fires. Existing precedents:
  - `Other Relative` -> `[null, null, consanguineal]`
  - `Adopted/Foster/Stepchild` (Ghana shared label) -> `[-1, 0, null]`
  - `X of head or spouse` / `X or X-in-law` -> `[G, D, null]`
  - Guyana triple `Bro/Sis/B-In-Law/S-In-Law/Other Relative` -> `[null, null, null]`
  - Malawi `2004-05` bare `Other` & Uganda `2005-06` bare `other` -> `[null, null, null]`
    via wave-scoped read-time override in `_expand_kinship` (PR #1891, `.coder/ledger/1102-two-wave-kinship.md`).
- **Lookup precedence** (`tests/test_kinship_yml_hygiene.py`, GH #945 / #974):
  `_expand_kinship` looks up `label.strip().title()` first and raw `label.strip()`
  second, then applies country+wave scoped overrides when `method_name == "household_roster"`
  and `"t"` is in the index.
- **Per-country `CONTENTS.org` context** (read prior to build/audit):
  - `Timor-Leste/_/CONTENTS.org`: 2001/2007-08 cross-sections only (unreleased 900-HH panel); 2007-08 `q01a05y` label ages `0` (`Less than 1 year`, 736) and `98` (`98 years and more`, 1) fixed 2026-12-22.
  - `Cambodia/_/CONTENTS.org`: single wave `2019-20` (1,512 HH, quarter-year CSES sub-sample, province 23 Kep absent); `s02q05a` infant label (`Less than one year of age`, 109) served as `0`.
  - `Guyana/_/CONTENTS.org`: 3-level key `i=(ED, SN, HH)` / `v=(ED, SN)` (1,807 sample HH, 1,789 roster HH / 7,827 persons); GH #698 kinship note documents codes 7 (`[1, 0, null]`, 136), 8 (`[null, null, null]`, 459), and notes code 9 (`Servant/Employee/Other non-relative`, `[0, 0, servant]`, 81) was left unruled.
  - `Azerbaijan/_/CONTENTS.org`: single wave `1995` (2,016 HH across 168 `ppid` PSUs, 3-frame design: Baku / outside Baku / registered IDPs; 11 occupied raions excluded).
  - `Kosovo/_/CONTENTS.org`: single wave `2000` (2,880 HH across 360 PSUs, 12 domains with separate Serb frame); see “Household roster relationship codes and 8-byte label truncation (GH #1103)” for the integer decoder and colliding labels.

---

## §4 Invariants & assumptions

- Per `STANDING.md §4`: sanctioned IO only (`Country`, `get_dataframe`, `countries_root`,
  `_categorical_key_column`); no `pd.read_stata`, `pyreadstat`, or `dvc` CLI calls.
- **Read-time vs build-time cache boundary**: `Country._finalize_result` is in
  `_build_registry._EXCLUDED_CALLABLES`, and `kinship.yml` is read only by
  `_load_kinship_map` inside `_expand_kinship`. Therefore neither editing `kinship.yml`
  nor extending `_expand_kinship`'s wave-scoped override moves any `Wave._input_hash`
  or `Country._table_cache_hash` across all 37 `household_roster` countries (142 wave
  hashes). By contrast, editing a wave's `data_info.yml` (e.g., Kosovo `converted_categoricals: false`
  for GH #1103) moves that wave's and country's `household_roster` hashes, and editing
  a country `categorical_mapping.org` (e.g., `GhanaLSS` or `EthiopiaRHS`) moves every
  wave hash in that country.
- **Diagnostic isolation**: `lsms_library/_nonisa_kinship_conflations_audit.py` is
  never imported by any package module or builder and never enters `_BUILD_TRANSFORMS`.
- **Derived-table invariance**. The counterfactuals check that
  `roster_to_characteristics` returns equal frames before and after
  the proposed reclassifications in all five held countries.
- **Kosovo 2000 after #1103**. The roster in `Kosovo/2000/_/data_info.yml`
  now sets `converted_categoricals: false`. Compare each observed relationship
  code to its questionnaire label and kinship tuple on the served person.
  The 71 responses to code 12 belong to `Other relative`. Only code 15
  (12 people) reaches the shared bare `Other` key.
- **Historical comparison**. On `a46b6e7d94cadbdf921c44a264a8208bc22f2385`
  the same keyed comparison established the tuples served for each of
  14 observed codes from the 8-byte Stata labels. Preserve those observations
  and the full-label target for each code from the same revision in the
  diagnostic alone. Five truncated keys disappeared in #2757 and
  four are still needed for India. Looking up the old labels in today's
  dictionary would report 4,736 differences instead of the historical
  1,706. No observation is available for code 13.
- **Pre-kinship remapping in other countries**: `GhanaLSS 2012-13` (GLSS6 code `11: Other`,
  14 rows alongside `10: Non_relative`) is remapped to `Non-relative` in
  `GhanaLSS/_/categorical_mapping.org::relationship` before `_expand_kinship`;
  `EthiopiaRHS 1989` (code `9: Other`, 66 rows) is mapped to `Other unrelated person`
  at build time via `erhs_relation_1989`. Neither reaches `kinship.yml`'s `Other:` key
  under default reads.

---

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Raw `.dta` code & value-label inspection | reuse `get_dataframe` (`convert_categoricals=False/True`) | Sanctioned reader; exposes both raw numeric codes and Stata value labels without `pyreadstat`/`pd.read_stata` |
| Served roster loading | reuse `Country(c, preload_panel_ids=False).household_roster()` with `@lru_cache` | Uses warm L2 parquet cache; loads each country once per process |
| Kinship lookup & counterfactuals | reuse `_load_kinship_map` + `_expand_kinship` semantics | Exact parity with production `stripped.title()` -> `stripped` lookup and scoped overrides |
| Org-table key column detection | reuse `country._categorical_key_column` | Avoids positional column guesses across country `categorical_mapping.org` tables |
| Derived characteristics invariance | reuse `transformations.roster_to_characteristics` | Authoritative derived table builder |
| Kosovo history and current check | extend the diagnostic and its test only | Reuse `format_id`, `_tuple_key`, the full code card and live kinship lookup. Require a one-to-one join with no missing or extra people. Report aggregate counts only. |
| Static 38-country bare-`Other` census & held 5-country diagnostics | new (`lsms_library/_nonisa_kinship_conflations_audit.py`) | Read-only diagnostic surface required for GH #1102 decision evidence; strictly unimported by package/builders |

---

## §6 Open questions for the human (decision items for GH #1102)

1. **`Adopted/Stepchild` (Timor-Leste `2007-08`, 246 rows) & `Adopted Child/Foster Child` (Cambodia `2019-20`, 9 rows)**:
   Move both in `kinship.yml` to `[-1, 0, null]`, matching Ghana's `Adopted/Foster/Stepchild: [-1, 0, null]`?
   (Timor-Leste `2001` `child/adopted child`, 4,790 rows, keeps `[-1, 0, consanguineal]` while `Adopted Child` remains `consanguineal`.)
2. **`Servant/Employee/Other Non-Relative` (Guyana `1992`, 81 rows across 55 HH; 30 children `<15`, 5 aged `2-4`, median age `16.0`)**:
   Move from `[0, 0, servant]` to `[0, 0, null]` (strict `#698` null-component rule between `servant` and `unrelated`) or `[0, 0, unrelated]`? Also decide Cambodia `2019-20` `Other non-relative including boarder` (2 rows, currently `[0, 0, guest]` — conflates `unrelated` and `guest`).
3. **Bare `Other` (49 held non-ISA rows outside PR #1891's Malawi/Uganda scope: Azerbaijan `1995` 9, Kosovo `2000` 12, Timor-Leste `2001` 11, Timor-Leste `2007-08` 17)**:
   - Option A (shared default): change `Other: [0, 0, unrelated]` in `kinship.yml` to `[null, null, null]` (0 cache hashes moved; subsumes PR #1891's Malawi/Uganda scope; moves all 4 remaining non-ISA waves = 49 rows, and 0 other confirmed bare-`Other` waves in this census). The census is static outside the five held countries. Direct reads of unexamined source labels and scripts remain unverified.
   - Option B (wave-scoped read-time rule in `_expand_kinship`, 0 cache hashes moved): extend PR #1891's scope dict to `Azerbaijan 1995` (explicit `Not related` exists alongside `Other`, exact Malawi/Uganda card shape) and optionally `Kosovo 2000` + `Timor-Leste 2001/2007-08` (where `Other relative`, `Servant`, `Tenant` are separate but no `Non-relative` code exists, yet demographic profiles still span infants/children and elderly kin).
   - Note also `GhanaLSS 2012-13` (14 rows, remapped pre-kinship to `Non-relative`) and `EthiopiaRHS 1989` (66 rows, mapped at build time to `Other unrelated person`), which require config/org edits if reclassified.

**Already addressed in #2757 (#1103)**. The 1,706 historical tuple errors
were 971 Son/Daughter-in-law, 22 Father/Mother-in-law and 187
Brother/Sister-in-law (blood instead of marriage), 455 Niece/Nephew
(distance 2 instead of 1), and 71 Other relative
(`[0,0,unrelated]` instead of `[null,null,consanguineal]`).
The decoder changes one Kosovo wave and one country roster hash.
The #1102 classification decisions above remain open.

---

### Phase 3 — verification

- `lsms_library/_nonisa_kinship_conflations_audit.py` — OK (§§2, 4, 5): read-only diagnostic module using only sanctioned IO (`Country`, `get_dataframe`, `countries_root`, `_load_kinship_map`, `_categorical_key_column`, `roster_to_characteristics`); AST-verified unimported by any package module or builder; zero presence in `_build_registry._BUILD_TRANSFORMS`.
- `tests/test_gh1102_nonisa_kinship_conflations.py` — OK (§§3, 4): offline unit + structural isolation + 38-country static bare-`Other` census tests pass, and `@pytest.mark.requires_s3` held-data tests pin exact counts, code cards, demographic profiles, counterfactual shifts, Kosovo `#1103` truncation counts, and `household_characteristics` frame equality across all 5 non-ISA countries with zero real household IDs and zero hardcoded 64-char hex hashes.
- Cache boundary — OK (§4): zero existing `lsms_library/` framework, config, `kinship.yml`, or `CONTENTS.org` files modified; `0` cache hashes moved; `scripts/api_surface_audit.py --strict` exits 0.

- `_held_relationship_source`, `_kosovo_code_comparison` and `audit_kosovo`
  — OK (anchored on §§2–5). Independent comparisons before and after #1103
  matched 17,917 people across 14 observed codes. The diagnostic reports
  1,706 historical tuple errors and zero current label or tuple mismatches.
  Synthetic tests detect equal-count swaps, duplicate or missing people,
  and changes to the live dictionary without revising the historical count.
- `find_bare_other_kinship_keys` and the #1102 tests — OK (anchored on §§3–6).
  The five retired Kosovo keys remain absent. Held checks still find 49
  bare Other responses. No #1102 policy change was applied. In the
  combined #2757 and #2752 checkout, 65 offline and 8 held-data checks
  passed, including Kosovo Country and Feature parity.
