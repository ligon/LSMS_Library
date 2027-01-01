# Prior-Art Ledger — Togo harvest condition, GH #1697 item 4

**Search tier used** — ripgrep and local Git history at
`4790785935d3e3d49409c40fa5fba3d38d57fcf1`, following the offline
substitutes in AGENTS.md. See also ledgers 1540, 1968, 1698, 757 and
`feature-canonical-crop-production`. Line references below are to that base.

## §1 Task, restated

Apply @ligon's 2026-12-31 decision in #1697 comment 8243789319 to
Togo 2021-22 `crop_production`. Give `s16cq16d` codes 3, 4 and 5 the
distinct canonical forms `tuber`, `pod` and `bunch`. Keep the recorded
answer in `condition_native`. The prior wave has a different instrument.
Other parts of #1697, including panel identity, are outside this change.

## §2 Existing machinery

| Symbol | Path at base | Role and coverage | Decision |
|---|---|---|---|
| `_conditions` | `Togo/2021-22/_/crop_production.py:56–82` | Sole caller reads the numeric state, validates the wave's eight keys and reads the labelled state independently. Covered by `test_togo_2021_wave.py`. | Retain strict lookup, coercion and native read. |
| `crop_condition_codes` | `lsms_library/ehcvm.py:247` | Nullable integer mapping kernel from #1540, tested by `test_ehcvm_condition_helpers.py`. | Reuse in the existing decoder. |
| `harmonize_crop_condition_ehcvm2` | `Togo/2021-22/_/categorical_mapping.org:144` | Wave-local table introduced with the eight-code fold in `0bfca0816`. | Change only three preferred labels. |
| `_crop_conditions` | `Togo/2018/_/crop_production.py`, `Togo/_/categorical_mapping.org:758` | Five-answer code list covered by `test_ehcvm_crop_production_condition.py`. | Earlier-wave control. |
| `_finalize_result`, `_harmonize_country_frame` | `country.py:6385,6626`, `feature.py:1121` | Sample join, empty-payload removal, crop to `j` and canonical grain. | Compare Country and Feature across both waves. |
| `_input_hash`, `_table_cache_hash`, `_script_wave_key` | `country.py:2531,7047,15471` | Whole wave Org and module inputs, country union, script stamp. | Measure Togo keys in fresh processes with cleared registry memos (#1966). |
| `_survey_median_factors`, `harvest_kg_factors`, `median_price_valuation` | `transformations.py:6476,7337,12136` | Condition can affect grouping, including explicit price keys. | Compare computed outputs before reversing any index labels. |

## §3 Definitions and conventions in force

- Inherit STANDING.md §§3–4 and CLAUDE.md, “Cache Behavior”.
- `lsms_library/data_info.yml:2799–2895` defines physical form at measurement,
  the missing-key sentinel and literal native column. The form alone conveys
  neither moisture nor shelling. The vocabulary anchor also serves
  `Condition_sold`, `crop_disposition.condition` and `planned_crop_sales.condition`
  (lines 3398, 3756, 4663). Add no spelling aliases or sold-state mapping.
- `Togo/_/CONTENTS.org:901–930,1152–1189,1645–1647` records the two lists
  and red-team F6. “Still WAITING (not ruled)” describes the earlier decision
  state. The new ruling supersedes that entry for item 4.

## §4 Invariants and assumptions

- The 2018 file under `Data1` has five answers to `s16cq12c` despite
  eight on the printed forms. Its codes 3–5 stay `shelled`, `unshelled` and
  `shell_not_applicable`. The later state is `s16cq16d`. The neighbouring
  `s16cq16c` is a kilogram total. Check both label dictionaries by source.
- `Togo/_/data_scheme.yml:217–244` and the 2021-22 producer's tail preserve
  grain, quantities, units, sale placement and derivation keys. A missing
  state or a separate Farm-level sale keeps `unknown_condition` and native NA.
- Baseline private replay reproduces 1,032 rows pooled at `other_condition`.
  Code 4 is labelled but absent, so it needs an invented positive example.
  Wave has 11,565 and 11,549 rows respectively. Removing wholly empty payloads
  explains the 2018 Country count of 11,563. Country and Feature each serve
  23,112 unique keys. Compare complete frames, including native answers.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Canonical condition | Extend the existing wave dictionary and vocabulary. | No conflict with registered forms. Dryness-qualified pod labels require extra information. |
| Native condition | Preserve the independent labelled read exactly. | A fold cannot reconstruct the original answers. |
| Verification | Extend Togo's independent eight-answer oracle and exercise the producer on invented data. | Include the absent code, blanks and off-card values. Compare both waves, key hashes and transformations with aggregate-only private evidence. |

## §6 Open questions for the human

None for item 4. The coordinator retains independent review, integration and
the remaining #1697 work.

---
### Phase 3 — verification

Implementation `ffa5f2d0c7e72e9e1950d70fb1aa1ebb7c41069d`, compared with the
base above using the private Togo inputs.

- **Wave table and vocabulary — OK (§§2–5).** Only preferred labels 3–5
  changed. The shared vocabulary grew from 29 to 32 with no spelling variants.
  The independent eight-code test failed on the old fold and the spelling
  check failed with the table change alone. The final synthetic test detects
  reverting any single target, including the unobserved code 4.
- **`_conditions` — OK (§§2–4).** The shared kernel matched the original on
  six synthetic carriers under each dictionary. Missing and incomplete
  tables still fail. The native read and all other producer logic match the
  base AST outside the import and kernel call.
- **Serving — OK (§§3–5).** Both source dictionaries and all harvest
  keys, states, answers and quantities matched through Wave and finalization.
  Country and Feature retain the §4 counts and unique grain. Reversing only
  the 1,032 promoted index entries restores every served frame digest.
- **Transformations — OK (§§2, 4).** Harvest kg with and without price
  inference, sold factors, revenue, diversity and crop-only price payloads
  match. Explicit crop-and-condition pricing loses estimates where the new
  form has no eligible sale. An independent median calculation reproduced
  both outcomes. No new estimates appear, and all estimates available under
  both mappings agree.
- **Freshness — OK (§2).** All 20 declared Togo country keys and 20 later
  wave keys moved, with zero earlier wave key or build-transform changes.
  Only the 2021-22 import fingerprint moved. The ordinary stale read rebuilt
  a fresh full manifest. A new process matched all 36 candidate comparisons.
  With no cache and strict grain/read checks, all 13 full-build comparisons
  matched as well.
- **Regression controls — OK (§5).** One worker, 63 standard tests and
  16 separately staged Togo harvest tests passed. Strict API audit passed.
  The private dispatch report records commands, aggregate evidence, the
  condition-keyed valuation effect and the limits of this Togo-only replay.

### Panel integration

A state and its native wording can move together to the wrong plot without
changing either marginal or their joint counts. The merged checks should
also match the survey codes to each serving key. Construct the Togo panel
household from the weights and 2018 cover using the existing test oracle.
Use the survey's field and parcel and the crop vocabulary, independently of
the two outcomes, and reject duplicated or missing keys. The sales-only
Farm-level check remains separate. No production changes.

The keyed test and both nearby release checks passed for 2021–22. The
new synthetic control rejects two state-pair transfers, a duplicated key
and a missing key, while accepting reordered observations. The source
comparison covers 10,877 harvest plots. A household's crop can occupy
more than one plot.

### Size of the valuation loss (review of 2026-12-31)

`median_price_valuation` with `geo_levels=['v']` and
`item_keys=('crop', 'condition')`, harvests in kg, comparing the served table
with the same table after folding `tuber`, `pod` and `bunch` back into
`other_condition`. In 2021-22 the priced rows fall from 10,291 to 10,287. The
four lost are all `Autre crop` / `tuber`. Two of them had a value, FCFA 30,600
of 1,021,557,819. No row gains a price and no other price changes. 2018 does not
move, and neither wave moves with `item_keys=('crop',)`.
