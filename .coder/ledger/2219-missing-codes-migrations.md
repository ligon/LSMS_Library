# Prior-Art Ledger — 2219 remaining local missing-code migrations and audits

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md` and
> `.coder/ledger/1983-missing-codes.md` (§§1–12). Edit in place; git history
> is the journal.

**Search tier used:** ripgrep + git (floor) + direct inspection of held source
files in the private L1 cache (`missing_codes=False` and `StataReader` with
`convert_missing=True`).

## §1 Task, restated

Issue `#2219` completes the four local missing-code items queued by PR `#2155`
(`.coder/ledger/1983-missing-codes.md` §9.3) after five other local masks were
migrated into per-country `_/missing_codes.yml`:

1. **Niger `community_prices` (`#1088`)**: separate the unlabelled CS07 missing
   codes (`9999`, `99999`, `9999.9` / `9999.900390625`) out of
   `lsms_library/countries/Niger/_/niger.py` (`_COMMUNITY_PRICE_SENTINELS` /
   `_COMMUNITY_QUANTITY_SENTINELS` in `_community_price_slots`) into
   `lsms_library/countries/Niger/_/missing_codes.yml`, leaving only the
   positivity rule (`qty > 0`, `Price > 0`) in `niger.py`.
2. **Niger `crop_production` (`#865` / `#1436` / `#1462` / `#1560`) and
   `plot_inputs` (`#865`)**: migrate all unlabelled all-nines missing codes from
   `Niger/2011-12/_/crop_production.py`, `Niger/2014-15/_/crop_production.py`,
   `Niger/2021-22/_/plot_inputs.py`, and the corresponding `derivation_inputs`
   row-selection helpers in `Niger/_/niger.py` into
   `lsms_library/countries/Niger/_/missing_codes.yml`, removing the redundant
   local `*_SENTINELS` constants and `_na_exact` masks from the wave scripts.
3. **Mali `people_last7days` hours (`2014-15` and `2017-18`)**: audit
   `_HRS_SENTINELS = [99, 999, 9999]` in `Mali/2014-15/_/people_last7days.py`
   and `Mali/2017-18/_/people_last7days.py` against the held files and `#1983`
   rules (Tier A `role: decode` vs Tier B curated vs defensive local guard).
4. **Côte d'Ivoire `shocks` (`stata_missing_map`)**: audit
   `CotedIvoire/2018-19/_/data_info.yml` (`Menage/s14_me_CIV2018.dta`) and
   `CotedIvoire/2021-22/_/mapping.py` (`s14b_me_civ2021.dta`) to verify Stata
   extended missing tags (`.d` -> `'Non-concerné'` -> `False`, ordinary `.` ->
   `NaN`) and confirm no rule moves to `CotedIvoire/_/missing_codes.yml`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `missing_codes.decode` / `apply_on_read` | `lsms_library/missing_codes.py:867,1149` | decodes tier-A (`role: decode`) and curated tier-B codes on `get_dataframe`; returns `(out, mask, reports)` | `tests/test_missing_codes.py`, `tests/test_gh1983_review_fixes.py` | **reuse** (including explicit `decode(..., copy=True)` in `derivation_inputs` helpers that run inside `missing_codes.native()`) |
| `missing_codes.native` | `lsms_library/missing_codes.py:1022` | opts reads inside `derivation_inputs` out of decoding so callers receive raw stored values | `tests/test_gh1983_review_fixes.py` | **reuse** |
| `Niger/_/missing_codes.yml` | `lsms_library/countries/Niger/_/missing_codes.yml` | curated tier-B missing-code decisions for Niger, hashed by name in `Wave._input_hash` | `tests/test_gh1983_review_fixes.py`, `tests/test_gh2161_census_code_values.py` | **extend** (+30 tier-B decisions: 14 CS07, 15 crop_production, 1 plot_inputs) |
| `_community_price_slots` / `_cs07_source_slots` | `lsms_library/countries/Niger/_/niger.py:3386,3567` | melts CS07 price/quantity triples; positivity filter + duplicate-entry handling | `tests/test_gh1087_niger_second_entries.py` | **edit**: remove sentinel constants/masks; decode copy in `_cs07_source_slots` for native `derivation_inputs` |
| `inputs_hh_crop_sale_single_row` / `inputs_dry_season_sold_kg_no_sale` | `lsms_library/countries/Niger/_/niger.py:1601,1811` | `derivation_inputs` callables running inside `native()` | `tests/test_gh1457_niger_multi_plot_sales.py`, `tests/test_niger_crop_sold_kg.py` | **edit**: decode working copy via `missing_codes.decode` for row selection while returning raw stored columns |
| `Mali/_/missing_codes_tier_a.yml` | `lsms_library/countries/Mali/_/missing_codes_tier_a.yml` | generated tier-A table; already decodes `EACIIND_p1.dta` `s04q24/25/26/47/48/49` `99: missing` (`role: decode`) | `tests/test_missing_codes.py` | **reuse** (no curated edit needed) |
| `stata_missing_map` | `lsms_library/local_tools.py:2335,2353`; `CotedIvoire/2018-19/_/data_info.yml:223-229` | overlays selected Stata extended missing tags (`.d` -> `'Non-concerné'`) at read time | `tests/test_gh1561_scoped_stata_missing_map.py` | **reuse** (audit-only; no move) |

## §3 Definitions & conventions in force

- **Policy and tiers (R1–R6, option (b))**: `.coder/ledger/1983-missing-codes.md`
  §§1, 5, 8, 9; `lsms_library/missing_codes.py:1-38`.
  - Tier A lives ONLY in generated `_/missing_codes_tier_a.yml`; putting a
    labelled code in curated `_/missing_codes.yml` raises
    `MissingCodeConfigError` (`missing_codes.py:725-728`).
  - Curated `_/missing_codes.yml` accepts finite numbers ONLY (Stata tags like
    `'.d'` are refused by `_decision_code`, `missing_codes.py:424-432`).
  - Every curated decision requires non-empty `evidence` (`kind` in
    `EVIDENCE_KINDS` and `locator`) and is placed only on observed variables
    holding actual evidence (consistent with commit `13a0639a0`).
  - `tests/test_gh2161_census_code_values.py:253-260` identifies GH `#2161`
    decisions by `issue` locators starting with `"GH #2161"`; non-`#2161`
    decisions must NOT start an `issue` locator with `"GH #2161"`.
- **Niger `CONTENTS.org` idiosyncrasies**:
  - Community prices `#1088` (`Niger/_/CONTENTS.org:2118-2124`): 2014-15
    `comprixcs07.dta` quantity columns are Stata doubles storing
    `9999.900390625 = float(np.float32(9999.9))`, with no value labels; 76
    served 2014-15 quantities (43 / 32 / 1 across slots 1 / 2 / 3) match it.
  - `#865` value sentinels (`Niger/_/CONTENTS.org:1382-1443`): unlabelled
    all-nines codes differ in width across waves (`999999` / `9999999` in
    2011-12 rainy; `9999` / `9999999` in 2014-15; `9999` in 2021-22
    `s16bq03a`, where `CONTENTS.org:2733-2737` notes the recorded
    contradiction that the single `s16bq03a == 9999` row is `s16bq01 = 1`
    `Organic manure`, not inorganic fertiliser).
  - `#1462` dry-season module (`Niger/_/CONTENTS.org:3351-3420`):
    `ecvmaas3e_p1.dta` uses `99999` on `as03eq09a` (1), `as03eq09c` (42),
    `as03eq11c` (39) and `9999999` on `as03eq12` (1); `as03eq11a` has max
    `900` (0 sentinel rows).
  - `#1560` sold kilograms (`Niger/_/CONTENTS.org:4864-4910`): 2011-12 rainy
    `as02eq12c` uses `9999` (10 rows, ruled missing 2026-11-12 "Sold-kg
    details" (b)); 2011-12 dry `as03eq11c` uses `99999` (39 rows); 2014-15
    `AS02EQ12C` uses `9999` (11 rows).
- **Mali `CONTENTS.org` idiosyncrasies**:
  - `Mali/_/CONTENTS.org:445-452, 3438-3467`: 2014-15 `people_last7days`
    computes annual-average weekly hours `(months * hours * days) / 52` from
    `s04q24/25/26` and `s04q47/48/49`, each carrying sole Stata label
    `99 = 'Manquant'` (already Tier A `role: decode` in
    `Mali/_/missing_codes_tier_a.yml`). After decoding `99`, all values are
    in range (`<= 12`, `<= 24`, `<= 31`); the 19 totals > 168 h/week are
    two-job sums with no missing-value code involved.
- **Côte d'Ivoire `CONTENTS.org` idiosyncrasies**:
  - `CotedIvoire/_/CONTENTS.org:1762-1806`: only 2018-19
    `Menage/s14_me_CIV2018.dta` opts into `stata_missing_map` on
    `s14q04a/b/c/e/f` (`.d` -> `'Non-concerné'` -> `False`: 904 / 1,724 /
    3,440 / 2,516 / 1,820 cells; 10,404 total; `s14q04d` has 6,463 unlabelled
    `.d` left as NA; all six have 272,046 ordinary `.` left as NA).
    2021-22 `s14b_me_civ2021.dta` has zero extended missing tags (`.a`..`.z`
    = 0 across all six `s14bq04a..f`; 299,224 ordinary `.` and 7,588 finite
    each).

## §4 Invariants, measurements & landmines

### 4.1 Held-file census (exact stored values, `missing_codes=False`)

**Item 1 — Niger CS07 community prices (`#1088`):**

| file | variable | role | observed sentinel cells | decision |
|---|---|---|---|---|
| `ecvmacoms07_p1.dta` | `cs07q03/06/09` | Price | 0 (`9999`, `99999`) | none (unobserved; avoids missing-column refusal in `_coms_p1` test) |
| `ecvmacoms07_p1.dta` | `cs07q04` | Qty 1 | `9999`: 1,768 (beside `#2161` `9998`: 2, cond `999`) | `[9999]` tier B `missing` |
| `ecvmacoms07_p1.dta` | `cs07q07` | Qty 2 | `9999`: 2,045 | `[9999]` tier B `missing` |
| `ecvmacoms07_p1.dta` | `cs07q10` | Qty 3 | `9999`: 2,168 | `[9999]` tier B `missing` |
| `ecvmacoms07_p2.dta` | `cs07q03` | Price 1 | `99999`: 2,156 | `[99999]` tier B `missing` |
| `ecvmacoms07_p2.dta` | `cs07q06` | Price 2 | `99999`: 2,495 | `[99999]` tier B `missing` |
| `ecvmacoms07_p2.dta` | `cs07q09` | Price 3 | `99999`: 2,710 | `[99999]` tier B `missing` |
| `ecvmacoms07_p2.dta` | `cs07q04` | Qty 1 | `9999`: 2,183 | `[9999]` tier B `missing` |
| `ecvmacoms07_p2.dta` | `cs07q07` | Qty 2 | `9999`: 2,495 | `[9999]` tier B `missing` |
| `ecvmacoms07_p2.dta` | `cs07q10` | Qty 3 | `9999`: 2,699 | `[9999]` tier B `missing` |
| `comprixcs07.dta` | `cs07q04` | Price 1 | 0 (`9999`, `99999`) | none (unobserved) |
| `comprixcs07.dta` | `cs07q06` | Price 2 | `99999`: 2 | `[99999]` tier B `missing` |
| `comprixcs07.dta` | `cs07q08` | Price 3 | `99999`: 3 | `[99999]` tier B `missing` |
| `comprixcs07.dta` | `cs07q05` | Qty 1 | `9999.900390625`: 43 (beside `#2161` `9997`: 1) | `[9999.9, 9999.900390625]` tier B `missing` |
| `comprixcs07.dta` | `cs07q07` | Qty 2 | `9999`: 2; `9999.900390625`: 32 | `[9999, 9999.9, 9999.900390625]` tier B `missing` |
| `comprixcs07.dta` | `cs07q09` | Qty 3 | `9999`: 3; `9999.900390625`: 1 | `[9999, 9999.9, 9999.900390625]` tier B `missing` |
| `COMPRIXC07P2.dta` | `CS07Q04..09` | Price/Qty | 0 | none (unobserved) |

Duplicate-row invariance checked: `codes.duplicated(keep='first')` count before
vs after decoding is `0 -> 0` (`ecvmacoms07_p1`), `13,478 -> 13,478`
(`ecvmacoms07_p2`), `0 -> 0` (`comprixcs07`), `1 -> 1` (`ecvmaas3e_p1`) — 0
rows change duplicate status.

**Item 2 — Niger `crop_production` & `plot_inputs` (`#865` / `#1436` / `#1462` / `#1560`):**

| file | variable | observed sentinel cells | decision |
|---|---|---|---|
| `ecvmaas2e_p2.dta` | `as02eq07a` | `999999`: 11 | `[999999]` tier B `unknown` |
| `ecvmaas2e_p2.dta` | `as02eq07c` | `999999`: 11 | `[999999]` tier B `unknown` |
| `ecvmaas2e_p2.dta` | `as02eq12a` | `999999`: 3 | `[999999]` tier B `unknown` |
| `ecvmaas2e_p2.dta` | `as02eq12c` | `9999`: 10 | `[9999]` tier B `missing` |
| `ecvmaas2e_p2.dta` | `as02eq13` | `9999999`: 2 | `[9999999]` tier B `unknown` |
| `ecvmaas3e_p1.dta` | `as03eq09a` | `99999`: 1 | `[99999]` tier B `missing` |
| `ecvmaas3e_p1.dta` | `as03eq09c` | `99999`: 42 | `[99999]` tier B `missing` |
| `ecvmaas3e_p1.dta` | `as03eq11a` | 0 (max `900.0`) | none (unobserved) |
| `ecvmaas3e_p1.dta` | `as03eq11c` | `99999`: 39 | `[99999]` tier B `missing` |
| `ecvmaas3e_p1.dta` | `as03eq12` | `9999999`: 1 | `[9999999]` tier B `missing` |
| `ECVMA2_AS2E1P2.dta` | `AS02EQ07A` | `9999`: 23 | `[9999]` tier B `unknown` |
| `ECVMA2_AS2E1P2.dta` | `AS02EQ07C` | `999999`: 23; `999998`: 1 | `[999999]` tier B `missing`, `[999998]` tier B `unknown` |
| `ECVMA2_AS2E2P2.dta` | `AS02EQ12A` | `9999`: 7 | `[9999]` tier B `unknown` |
| `ECVMA2_AS2E2P2.dta` | `AS02EQ12C` | `9999`: 11 | `[9999]` tier B `missing` |
| `ECVMA2_AS2E2P2.dta` | `AS02EQ13` | `9999999`: 7 | `[9999999]` tier B `unknown` |
| `s16b_me_ner2021.dta` | `s16bq03a` | `9999`: 1 | `[9999]` tier B `unknown` |

**Item 3 — Mali `people_last7days` hours (`2014-15` and `2017-18`):**

| file | variable | value labels | tier A entry | max | counts (`99` / `999` / `9999`) | verdict |
|---|---|---|---|---:|---|---|
| `2014-15/Data/EACIIND_p1.dta` | `s04q24` | `{99: 'Manquant'}` | `role: decode`, `{99: missing}` | 99 | 605 / 0 / 0 | Already Tier A `decode`; `999`/`9999` unobserved |
| `2014-15/Data/EACIIND_p1.dta` | `s04q25` | `{99: 'Manquant'}` | `role: decode`, `{99: missing}` | 99 | 567 / 0 / 0 | Already Tier A `decode`; `999`/`9999` unobserved |
| `2014-15/Data/EACIIND_p1.dta` | `s04q26` | `{99: 'Manquant'}` | `role: decode`, `{99: missing}` | 99 | 531 / 0 / 0 | Already Tier A `decode`; `999`/`9999` unobserved |
| `2014-15/Data/EACIIND_p1.dta` | `s04q47` | `{99: 'Manquant'}` | `role: decode`, `{99: missing}` | 99 | 177 / 0 / 0 | Already Tier A `decode`; `999`/`9999` unobserved |
| `2014-15/Data/EACIIND_p1.dta` | `s04q48` | `{99: 'Manquant'}` | `role: decode`, `{99: missing}` | 99 | 203 / 0 / 0 | Already Tier A `decode`; `999`/`9999` unobserved |
| `2014-15/Data/EACIIND_p1.dta` | `s04q49` | `{99: 'Manquant'}` | `role: decode`, `{99: missing}` | 99 | 148 / 0 / 0 | Already Tier A `decode`; `999`/`9999` unobserved |
| `2017-18/Data/eaci17_s04p1.dta` | `s4q15` | none | none | 12 | 0 / 0 / 0 | Unobserved; defensive local guard only |
| `2017-18/Data/eaci17_s04p1.dta` | `s4q16` | none | none | 31 | 0 / 0 / 0 | Unobserved; defensive local guard only |
| `2017-18/Data/eaci17_s04p1.dta` | `s4q17` | none | none | 18 | 0 / 0 / 0 | Unobserved; defensive local guard only |
| `2017-18/Data/eaci17_s04p1.dta` | `s4q30` | none | none | 12 | 0 / 0 / 0 | Unobserved; defensive local guard only |
| `2017-18/Data/eaci17_s04p1.dta` | `s4q31` | none | none | 30 | 0 / 0 / 0 | Unobserved; defensive local guard only |
| `2017-18/Data/eaci17_s04p1.dta` | `s4q32` | none | none | 15 | 0 / 0 / 0 | Unobserved; defensive local guard only |

No curated decision is added to `Mali/_/missing_codes.yml`: in `2014-15`, `99`
is a Tier-A labelled code (prohibited in `missing_codes.yml` by
`missing_codes._load_country`) already decoded by `get_dataframe`, while
`999`/`9999` and all `2017-18` values are unobserved. `_HRS_SENTINELS` remains
as a defensive local guard (also exercised by monkeypatched `get_dataframe` in
`tests/test_mali_2014_work_hours.py`) with updated comments in both scripts.

**Item 4 — Côte d'Ivoire `shocks` (`stata_missing_map`):**

| file | variable | rows | finite | ordinary `.` | `.d` | other tags | `stata_missing_map` |
|---|---|---:|---:|---:|---:|---|---|
| `2018-19/Data/Menage/s14_me_CIV2018.dta` | `s14q04a` | 285,824 | 12,874 | 272,046 | 904 | 0 | `.d` -> `'Non-concerné'` -> `False` |
| `2018-19/Data/Menage/s14_me_CIV2018.dta` | `s14q04b` | 285,824 | 12,054 | 272,046 | 1,724 | 0 | `.d` -> `'Non-concerné'` -> `False` |
| `2018-19/Data/Menage/s14_me_CIV2018.dta` | `s14q04c` | 285,824 | 10,338 | 272,046 | 3,440 | 0 | `.d` -> `'Non-concerné'` -> `False` |
| `2018-19/Data/Menage/s14_me_CIV2018.dta` | `s14q04d` | 285,824 | 7,315 | 272,046 | 6,463 | 0 | not mapped (unlabelled `.d` -> NA) |
| `2018-19/Data/Menage/s14_me_CIV2018.dta` | `s14q04e` | 285,824 | 11,262 | 272,046 | 2,516 | 0 | `.d` -> `'Non-concerné'` -> `False` |
| `2018-19/Data/Menage/s14_me_CIV2018.dta` | `s14q04f` | 285,824 | 11,958 | 272,046 | 1,820 | 0 | `.d` -> `'Non-concerné'` -> `False` |
| `2021-22/Data/s14b_me_civ2021.dta` | `s14bq04a..f` (each) | 306,812 | 7,588 | 299,224 | 0 | 0 | none (no extended tags present) |

No rule moves to `CotedIvoire/_/missing_codes.yml`: Stata format tags are
already NaN at read (and refused by `_decision_code`), and `stata_missing_map`
maps `.d` to the substantive `'Non-concerné'` -> `False` answer on 2018-19
`s14q04a/b/c/e/f` only.

### 4.2 Landmines

- **`derivation_inputs` runs inside `missing_codes.native()`** (`lsms_library/derivations.py`).
  Removing local sentinel filters from `_community_price_slots`,
  `inputs_hh_crop_sale_single_row`, and `inputs_dry_season_sold_kg_no_sale`
  requires those three `inputs_*` callables to decode a working copy via
  `missing_codes.decode(..., copy=True)` for row selection while returning the
  raw stored columns.
- **Decision-variable completeness check (PR `#2155` finding 2a)**:
  `missing_codes.decode` raises `MissingCodeConfigError` if any decision
  variable for a file is absent from the DataFrame. In
  `inputs_dry_season_sold_kg_no_sale`, `ecvmaas3e_p1.dta` also carries a `#2161`
  decision on `as03eq08`, so the frame passed to `decode` must include all
  decision columns (then return the original raw column subset).
- **Conflict avoidance**: do NOT touch `Niger/_/niger.py` lines ~1910–1935,
  `Mali/_/mali.py` lines ~2780–2810, `CotedIvoire/2021-22/_/mapping.py` lines
  ~910–945, or `{Niger,Mali,CotedIvoire}/_/CONTENTS.org` in git.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| CS07 price/quantity sentinels (`#1088`) | **reuse** `Niger/_/missing_codes.yml` | 14 curated tier-B decisions; positivity rule stays in `niger.py` |
| Crop & plot-input sentinels (`#865`/`#1436`/`#1462`/`#1560`) | **reuse** `Niger/_/missing_codes.yml` | 16 curated tier-B decisions; unit/kg/sale reconciliation stays in wave scripts |
| `derivation_inputs` native row-selection | **reuse** `missing_codes.decode(..., copy=True)` | keeps single source of truth in `missing_codes.yml` while returning raw stored values |
| Mali `people_last7days` hours | **reuse** `Mali/_/missing_codes_tier_a.yml` + keep defensive `_HRS_SENTINELS` | `2014-15` `99` is already Tier A `decode`; `999`/`9999` and `2017-18` are unobserved |
| Côte d'Ivoire `stata_missing_map` | **reuse** existing `stata_missing_map` | Stata extended tags are format-level, not curated numeric codes |

## §6 Open questions for the human

None. All four items follow the existing `#1983` / `#1088` / `#865` / `#1462` /
`#1560` / `#1561` maintainer rulings.

---
### Phase 3 — verification (filled at task end)

- `Niger/_/missing_codes.yml` (+30 tier-B decisions: 14 CS07 `#1088`, 15 ECVMA `crop_production` `#865`/`#1436`/`#1462`/`#1560`, 1 EHCVM 2021-22 `plot_inputs` `#865`) — **OK (§3, §4.1, §5)**: all 30 load cleanly via `missing_codes.country_specs('Niger')`, match held native cell counts in both `convert_categoricals=False` and `True` reads, and collide with neither `missing_codes_tier_a.yml` nor GH `#2161`'s manifest.
- `Niger/_/niger.py` (`_community_price_slots`, `_cs07_source_slots`, `inputs_hh_crop_sale_single_row`, `inputs_dry_season_sold_kg_no_sale`) — **OK (§2, §4.2, §5)**: sentinel constants removed; positivity filter preserved; `derivation_inputs` helpers reuse `missing_codes.decode(..., copy=True)` for native row selection while returning raw stored columns byte-identically (18/18 `derivation_inputs` frames `assert_frame_equal(..., check_exact=True)`).
- `Niger/{2011-12,2014-15}/_/crop_production.py`, `Niger/2021-22/_/plot_inputs.py`, `Niger/_/data_scheme.yml` (`Independent Wave Leaves` SHA-256 pin for `2021-22/_/plot_inputs.py`) — **OK (§4.1, §5)**: all local `*_SENTINELS` constants and `_na_exact` calls removed; cold rebuilds of `community_prices` (144,490 rows), `crop_production` (49,042 rows), and `plot_inputs` (97,345 rows) are 100% `assert_frame_equal(..., check_exact=True)` to baseline `1bc2b537f` (`attrs['missing_codes']` expands from 6 -> 20,811, 50 -> 242, and 92 -> 93 cells).
- `Mali/{2014-15,2017-18}/_/people_last7days.py` — **OK (§4.1, §5)**: audit-only, zero files modified in `Mali/` (0/34 tables and 0/136 wave hashes moved); no `Mali/_/missing_codes.yml` entry added (2014-15 `99` is already Tier A `role: decode`, 2,231 cells; `999`/`9999` and all 2017-18 values are unobserved); both wave frames (37,175 and 94,071 rows) are 100% `assert_frame_equal` to baseline.
- `CotedIvoire` `stata_missing_map` — **OK (§4.1, §5)**: audit-only, zero files modified in `CotedIvoire/` (0/23 tables and 0/138 wave hashes moved); held counts verified (`2018-19`: 10,404 mapped `.d` on `s14q04a/b/c/e/f`, 6,463 unmapped `.d` on `s14q04d`, 272,046 ordinary `.`; `2021-22`: 0 extended tags, 299,224 ordinary `.`).
- **Tests**: 1,047 passed, 0 failed (`-m "not requires_s3"` across missing-code, Niger, Mali, CIV, table-structure, and API-discoverability suites) + 75/75 held-data oracle test functions passed against the private L1 cache.

