# Prior-Art Ledger — issue 2163, Senegal unit code 129 is one unit, plain `paquet`

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not
connect in this session (CONNECTION_CLOSED), so call sites were swept with `rg`.
**Base:** `256224438` (GitHub development).  Branch `fix/2163-senegal-paquet`.

## §1 Task, restated

Ruling @ligon 2026-12-18: in Senegal, `food_acquired` unit code 129 is one unit,
plain `paquet`, in both waves; the "(250 g)" in its label is a defect, not a
stated weight.  Code 129 only: `Bouteilles` / `bouteille de moins de 50 cl`
(code 113) and `paquet (1 kg)` / unlabelled (code 999) stay undecided.

- **2018-19.** The consumption unit `s07bq03b` labels code 129 `paquet` and the
  last-purchase unit `s07bq07b` labels it `paquet (250 g)`.  The labels carry no
  code prefix, so `ehcvm.unit_match` compares folded labels and the #876
  valuation serves those purchases `Expenditure` NA.  Fix: a wave
  `LastPurchaseUnitCode` formatter that reads `s07bq07b` on `s07bq03b`'s
  spelling for code 129 (the Burkina Faso issue-1965 pattern).
- **2021-22.** Both variables carry code prefixes (`129. paquet (250 g)` and
  `129. Paquet`), so `unit_match` already reads them as code 129 and the
  purchases are valued.  The served `u` comes from `s07bq03b` through Senegal's
  `u` table (`129. paquet (250 g)` -> `Paquet (250 g)`), then
  `ehcvm.carry_unit_size` appends the size.  Fix: that one table cell ->
  `Paquet`, so 2021-22 serves `Paquet (<Size>)` as 2018-19 does.

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `LastPurchaseUnitCode` (Burkina 2021-22) | `countries/Burkina_Faso/2021-22/_/mapping.py:24-45` | `s07bq07b` on `s07bq03b`'s spelling for two sack codes | `tests/test_issue1965_burkina_unit_spelling.py` | **reuse the pattern** (new instance in Senegal 2018-19) |
| `LastPurchaseUnitCode` (Togo, Guinea-Bissau 2021-22) | `Togo/2021-22/_/mapping.py:158-170`, `Guinea-Bissau/2021-22/_/mapping.py:300-310` | same, other codes | `test_ehcvm_7day.py` totals | reference |
| `Wave.column_mapping` myvar formatter | `lsms_library/country.py:2433-2441` | a `mapping.py` function named like a myvar formats that column | indirectly | reuse |
| `ehcvm.unit_match`, `_unit_key` | `lsms_library/ehcvm.py:338-373, 579-595` | unit identity: code prefix if present, else folded label | `tests/test_ehcvm_7day.py` | reuse unchanged (out of scope: EHCVM-wide) |
| `ehcvm.carry_unit_size`, `served_unit_labels` | `lsms_library/ehcvm.py:478-576` | sized `u` = served base (country `u` table) + ` (<Size>)`; base baked into the parquet (GH #1224/#1454) | `tests/test_ehcvm_unit_size.py` | reuse unchanged |
| Senegal `u` table | `countries/Senegal/_/categorical_mapping.org:326-470` (row 352) | read-time and build-time map of raw unit labels; keyed on mojibake | `tests/test_ehcvm_unit_size.py`, served data | **extend: one cell** |
| `ehcvm._nsu_factor` / `derive_nsu_kg_factor` | `lsms_library/ehcvm.py:1092-1116, 1310-1333` | NSU `survey_kg` keyed on product/unit/size CODES read from the source; served label only for the exact-metric veto | `tests/test_ehcvm_unit_weights.py` | reuse; a label change cannot move it |
| `ehcvm._report_overruled_labels` | `lsms_library/ehcvm.py:1031-1051` | `StatedLabelOverruledWarning` where the table disagrees with a stated mass; fired only for Senegal's `Paquet (250 g)` | same | stops firing for Senegal (no stated mass left) |
| `food_audit.section_7b_unit_labels` / `last_purchase_screen` | `lsms_library/food_audit.py:759-818` | applies the wave's myvar formatters, so `valued_876` follows the build | `tests/test_food_audit_last_purchase.py` | reuse; pins move |
| `_food_iu._read_size` | `lsms_library/_food_iu.py:43-86` | `units='iu'` reads a stated size as exact (`metric`) | `tests/test_food_iu_*.py` | reuse; code-129 rows leave `metric` |
| `_s05_u_by_code` (community prices) | `countries/Senegal/2018-19/_/mapping.py` | 2018-19 community `u` through the same `u` table, by code, from 2018-19 household labels (`paquet`) | `tests/test_gh1226_senegal_community_prices.py` | unaffected (never sees `129. paquet (250 g)`) |

## §3 Definitions & conventions in force

- Categorical mappings resolve wave -> country -> global; a level's `.org` is a
  build input of every table of that level (CLAUDE.md "Categorical mappings ...",
  fact 3).  The `u` table is additive-merged with the global `u.org`; Senegal's
  row wins.
- EHCVM sized `u` is baked into the parquet by `carry_unit_size` (CLAUDE.md
  "Cache vs. API", GH #1224 / #1454), so the table edit must rebuild; it does,
  through the content hash.
- #876 valuation: NA where the last purchase used another unit or size
  (`Senegal/_/derivations.yml`, `Senegal::food_acquired::7day-purchase-at-last-purchase-unit-value`).
- #1452 NSU weight: unit and size read as codes (`Senegal/_/CONTENTS.org`, "EHCVM
  unit-weight table wired").
- A derived value is first-class (CLAUDE.md "Derived Values"); the formatter
  changes which rows the registered #876 function values, not the function.

## §4 Invariants & assumptions

- **The `u` crosswalk is keyed on mojibake and that is load-bearing**
  (`Senegal/_/CONTENTS.org` WARNING section).  The code-129 keys are ASCII; the
  edit must change one cell and no key.
- `paquet (250 g)` is the `s07bq07b` label of code 129 alone in 2018-19, and
  `paquet` the `s07bq03b` label of code 129 alone (measured on base: 68 / 67
  labels, no duplicate `_unit_key`).  So a label-keyed formatter is a code-129
  formatter.
- 2018-19's code-equal, label-different pairs are exactly 113, 129 and 999; the
  formatter must leave 113 and 999 mismatched (ruling).
- No two 2021-22 codes serve `Paquet` after the edit (`999. Paquet (1 Kg)` serves
  `Paquet (1 kg)`), so the relabel folds no keys.
- The registry `inputs` callables keep the file's own spelling
  (`ehcvm.inputs_last_purchase`), as in Burkina.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| 2018-19 purchase-unit identity for code 129 | reuse (Burkina/Togo/GB formatter pattern) | `ehcvm.py` is EHCVM-wide; a wave formatter is the established per-country lever |
| 2021-22 served label of code 129 | extend (one cell of Senegal's `u` table) | the label originates there; a formatter on `u` would bypass the table `carry_unit_size` reads |
| kilograms | reuse unchanged | NSU reads codes; `iu` and the inferred ladder follow the label automatically |

## §6 Open questions for the human

- Codes 113 and 999 in 2018-19 stay undecided by ruling.
- `lsms_library/ehcvm.py` docstrings (lines ~160-162 and ~1003) named Senegal's
  `Paquet (250 g)` as served.  [Review round 1, 2026-12-18: corrected.  The note
  that an edit there moves every EHCVM hash was wrong for prose: `_build_registry._norm`
  strips comments and docstrings, and the probe moved 0 of 3,057.]

## Draft PR body

Addresses #2163.

**Ruling** (maintainer, 2026-12-18): in Senegal, unit code 129 is one unit, plain `paquet`, in both waves; the "(250 g)" in its label is a defect.  Code 129 only: `Bouteilles` / `bouteille de moins de 50 cl` (code 113) and `paquet (1 kg)` / unlabelled (code 999) are left as they are.

### Change (Senegal's config; `ehcvm.py` prose only)

- `lsms_library/countries/Senegal/2018-19/_/mapping.py`: `LastPurchaseUnitCode` reads `s07bq07b`'s `paquet (250 g)` as `s07bq03b`'s `paquet`, and passes every other value through: the Burkina Faso issue 1965 pattern (also Togo and Guinea-Bissau 2021-22).  `ehcvm.unit_match` then matches those purchases and #876 values them.  `data_info.yml` gets a comment at `LastPurchaseUnitCode: s07bq07b`.
- `lsms_library/countries/Senegal/_/categorical_mapping.org`: one cell of the `u` table, `129. paquet (250 g)` -> `Paquet` (was `Paquet (250 g)`).  `ehcvm.carry_unit_size` composes `Paquet (<size>)`, 2018-19's label.
- `lsms_library/countries/Senegal/_/derivations.yml`: the #876 `rule` now says, as Burkina Faso's does, that 2018-19's `s07bq07b` passes through the formatter and the inputs keep the file's spelling, so `derive_ehcvm_purchase_value` on `derivation_inputs` gives NA for the 5,790 rows valued through it.  Apply `LastPurchaseUnitCode` to the inputs' `s07bq07b` and it reproduces every served 2018-19 value (0 NA, 0 mismatches; the 2 rows it values that are served NA are the near-zero-quantity-withheld entry's).  The 2018-19 served total is dated: 152,185,693.01.
- `lsms_library/ehcvm.py`: the module docstring and the `STATED_LABEL_TOLERANCE` comment no longer say Senegal serves `Paquet (250 g)`.  Prose only (the AST without docstrings is identical); no hash moves.

### Measured, cold (private roots, base `256224438` vs `9ee9091d1`; the reviewer re-measured on the merged base `af21638a8`)

- `food_acquired` 436,515 rows both sides; after renaming base's `Paquet (250 g)` the index is identical and `Quantity`, `Quantity_kg`, `Derivation` differ on 0 rows.  `Expenditure`: 5,790 2018-19 purchased paquet rows NA -> value (Petit 4,419, Moyen 1,076, Grand 265, unsized 30), +4,846,122.38 FCFA; no other change.  2021-22: 5,954 rows relabelled 1:1.
- `last_purchase_screen` 2018-19 `valued_876` 149,434 -> 155,224 against 155,782 by codes: the gap closes 6,348 -> 558 (the 113 and 999 pairs).
- `units='iu'`, code 129, 2021-22: 5,954 rows, 9,070.3 -> 3,185.0 kg; `metric_vs_survey_kg` 5,401 -> 0 (now `survey_kg` 5,950, `unit` 4).
- Default `food_quantities()` kg: 2018-19 399,822.6 -> 399,883.3, 2021-22 381,486.9 -> 381,486.0; `KgFactorSource` `survey_kg` 337,817 unchanged, `metric` 97,412 -> 97,408, `item_unit` 726 -> 752, `unit` 474 -> 485, `none` 86 -> 53.  33 2018-19 paquet rows gain a factor and 4 2021-22 paquet rows go from the label's 0.25 kg to `unit`.
- Other rows' inferred factors move through two inputs of the wave-free factor estimate: the newly valued 2018-19 rows and the 2021-22 relabel (the waves' paquet rows now pool under one label).  Non-paquet rows whose `units='iu'` factor moves, 2018-19 / 2021-22: 371 / 143 with both; the reviewer's split, 343 / 119 with the formatter alone and 29 / 25 with the `u` cell alone.  In 2021-22, 137 change factor in place and 6 change rung, all from the relabel: instant tea, `Tas (Petit)`, `item_unit` -> `unit`, 0.050 -> 0.140 kg per heap, the largest upward move.  10 of the 514 moved rows move by more than 2x (those 6, 3 `Verre` rows, 1 `Cube (Moyen)` row), the largest about 2 kg in total; 436 and 149 rows of the default table differ.
- `food_expenditures` 2018-19 147,339,570.63 -> 152,185,693.01 (149,432 -> 155,222 rows); `food_prices` +5,790 rows in 2018-19 (153 + 134 existing rows re-priced through the factor estimate); `unitvalue` +5,790 rows, nothing else.  2021-22 totals unchanged.
- #2154's opt-in `food_expenditures(valuation='purchase_gap_median')`, the reviewer's measurement on the merged tree: 2018-19 190,179,867 -> 195,866,492 FCFA (185,767 -> 192,264 rows); purchase gaps, both waves, 75,275 -> 69,485; rows filled 65,926 -> 66,633.  2021-22 unchanged.
- Frame-equal: assets, cluster_features, community_prices, crop_production, food_security, household_characteristics, household_roster, housing, individual_education, interview_date, livestock, people_last7days, plot_features, plot_inputs, plot_labor, sample, shocks, subjective_well_being.  `panel_ids` and `updated_ids` are committed JSON, untouched.
- The newly priced 2018-19 rows read the survey table's weights, so its doubtful paquet cells now price 2018-19 too: pasta `Grand` at 5 kg (55 rows, 80 FCFA/kg, as in 2021-22), biscuits `Moyen`/`Grand` at 2 / 4.04 kg (182 rows, 50 FCFA/kg), tea `Moyen` at 250 g (479 rows, 400 FCFA/kg against `Petit`'s 4,000).  And one cake row, a `Paquet (Moyen)` bought for 10,000 FCFA and weighed at 40 g by the table, is served at 250,000 FCFA/kg: the Site Q screen of 2018-19 `food_prices` now names 2 rows above 100x the cell's 90th percentile, not 1 (`LSMS_QUANTITY_STRICT` already raised on this wave).  Disclosed, not patched.
- Capeau-Dercon (before: 2018-19 `unsupported`, 2021-22 `exact` 0.25 with s.e. 0): now `price_equivalent_only` (a price equivalent with its s.e., not a factor) on 38 conversions by wave and 49 with `scopes={label: 'country'}`; 2 stay `unsupported`, and five goods return none.  Country scope: pasta 286 / 480 / 638 g, tea 45 / 72 g, milk powder 43 / 460 / 637 g.  Evidence only; full table in `Senegal/_/CONTENTS.org`.

### Cache

Senegal's 22 of 22 `Country._table_cache_hash` and 44 of 44 `Wave._input_hash` move; nothing else (22 / 547, 44 / 2,280, `build_transforms_fingerprint` 0 / 44, `framework_imports_fingerprint` 0 / 186).  Positive control (no-op in `df_data_grabber` and `ehcvm.unit_match`): 547 / 547, 2,250 / 2,280, 44 / 44, 72 / 186.  The review round (`62c85d9ef` -> `688b84678`: `ehcvm.py` prose, `.yml`/`.org` docs, a test) moves 0 of 3,057, Senegal included; its positive control moves 547 / 547, 2,250 / 2,280, 44 / 44, 72 / 186.

### Tests

New `tests/test_issue2163_senegal_paquet.py` (data-free, source-file and served tiers).  Re-pinned with dated comments: `tests/test_food_audit_last_purchase.py`, `tests/test_ehcvm_7day.py`, and the GH #1500 source guards in `tests/test_gh1500_senegal_missing_food_unit.py`.  Mutants caught: widening the formatter to code 113, reverting the `u` cell, removing the formatter, and (since the review round, in the data-free tier) serving another code as `Paquet`.  Before the merge, on the node (private roots, `-n 4 --dist=loadfile`, BLAS pinned) at `4afe6d079`: 22 files, 1,283 passed, 4 xfailed (the GH #1454 code-prefix xfails, pre-existing); at `4614abfd4`, 12 more Senegal/EHCVM files, 427 passed, and the Senegal cases of 11 cross-country files, 27 passed, 1 skipped.  The reviewer ran 168 files at the merged head `62c85d9ef`: 7,064 passed, 0 failed.  After the review round, at `688b84678`: the new file, `test_derivations`, `test_ehcvm_7day`, `test_ehcvm_unit_weights`, `test_categorical_mapping_resolution`, `test_build_transform_hash`, the three re-pinned files, `test_ehcvm_unit_size`, `test_food_iu_api`, `test_food_iu_ladder` and `test_no_c1_controls_in_curated_labels`: 854 passed, 1 skipped (`test_categorical_mapping_resolution.py:118`, which needs `LSMS_EXPECTED_ROOT`), 0 failed.

### Docs

`Senegal/_/CONTENTS.org` gets a dated entry with the ruling and these numbers, and dated bracketed notes at the superseded #1452 sentence ("The label stays"), the 2026-12-17 entry, the #876 NA counts and the #876 served total; `Senegal/_/derivations.yml` gets the rule sentence above and dated notes.  Outside Senegal, `Burkina_Faso/_/CONTENTS.org`'s section 7B screens quote two Senegal figures, which now carry dated notes (documentation only; no hash moves).  `transformations.py` uses `Paquet (250 g)` only as an example of a label that states a quantity, and is left alone.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

---
### Phase 3 — verification (fill at task end)

- Hash inputs are all in `9ee9091d1`; probe at `4afe6d079` equals it on 3,057 keys; the final ledger commit touches only `.coder/`.
- Review round 1 (2026-12-18): `62c85d9ef` -> `688b84678` moves 0 of 3,057 hashes (positive control 547 / 547, 2,250 / 2,280, 44 / 44, 72 / 186); registry function re-checked on the served table (5,790 NA on the file's spelling, 0 NA and 0 mismatches with the formatter); code-130 mutant (another code served `Paquet`) now caught by the data-free tier (1 failure).
- Base vs head, cold, private roots: `/global/scratch/users/ligon/tmp/sue-compute/out/s2163-{base-2562244,head-9ee9091}/` (pickles, `log.json`, `cd.log`, `paquet_cd*.csv`); comparison scripts in `/global/scratch/users/ligon/tmp/sue-compute/scripts2163/`.
- Mutants (local, data-free and source tiers): widen the formatter to code 113 -> 3 failures; revert the `u` cell -> 3 failures; remove the formatter -> 4 failures.
- `git diff --check 256224438...HEAD` clean; no closing keywords in commit messages or this body.
- Nothing written to `~/.local/share/lsms_library` or the shared fc_jevons cache (checked with `find -newermt`).
