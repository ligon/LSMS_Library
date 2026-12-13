# Prior-Art Ledger -- GH #833: Uganda Beans, Ginger and Soybean keep their states apart

> Per-task ledger.  Inherits `STANDING.md` (§0 baseline), `CLAUDE.md` and
> `lsms_library/data_info.yml`.  Edit in place; git is the journal.

**Search tier used:** ripgrep + git floor (gitnexus not used).  Anchors as of
development `3364ad412`.

## §1 Task, restated
Ruling @ligon 2026-12-01 on GH #833, Uganda part: keep processing states apart under
`labels='Aggregate'` exactly as the 2026-11-04 six-family rule did (PR #1534,
`3aefbbedf`).  Split now the three families whose source labels name a state:
Beans (food codes 140 `Beans (fresh)` / 141 `Beans (dry)`), Ginger (1352 `Ginger (fresh)`
/ 1353 `Ginger (powder)`) and Soybean (1761 `Soybeans (fresh)` / 1762 `Soybeans (dry)`).
The bare Aggregate name stays on the harvest state, because `harmonize_crop` reuses it
for the crop join (`crop_production.j` meets `food_acquired(labels='Aggregate').j`); the
harvest state is read off the crop `condition` counts.  Hold Peas (145/162) and Rice
(110/1101-1103), whose state is not named by every cell.  Millet 115 and Ethiopia are
unchanged.  Measure before and after: the conserved food-expenditure total and the
crop/sale join counts.  This is a runtime relabel only: `Preferred Label`,
`Nutrition Label`, every default (Preferred) read and every registered table's content
are unchanged.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `harmonize_food` `Aggregate Label` column | `lsms_library/countries/Uganda/_/categorical_mapping.org:30` (rows 140/141 :73-74, 1352/1353 :174-175, 1761/1762 :206-207) | the Preferred -> Aggregate map `_relabel_j` reads | `tests/test_gh833_uganda_aggregate_states.py` | extend: three cells change, the precedent's mechanism |
| precedent header comment | `categorical_mapping.org:19-29` | states the rule, the bare-name contract and what was not ruled | -- | extend (text) |
| `harmonize_crop` | `categorical_mapping.org:748` (210/211 Beans, 320 Soybean, 840 Ginger); comment :703-746 | crop labels that reuse the food Aggregate strings | `TestTheCropJoin` in the precedent test | reuse unchanged (no crop label moves) |
| `harvest_conditions` | `categorical_mapping.org:995` | the crop `condition` vocabulary (fresh / dry-at-harvest / dried x form) | `tests/test_uganda_crop_condition.py` | reuse (read only, to pick the harvest state) |
| `Country._relabel_j` | `lsms_library/country.py:4159` | resolves `labels='Aggregate'` to `Aggregate Label`, renames `j`, sums when `reaggregate` (derived tables), rename-only on `food_acquired`; last-row-wins per Preferred Label | `tests/test_label_selection.py` | reuse unchanged |
| `Country._FOOD_DERIVED` | `lsms_library/country.py:8021` | `food_expenditures` / `food_quantities` / `food_prices` derived at read time | per STANDING.md §2 | reuse unchanged |
| `harmonized_food_labels` | `lsms_library/countries/Uganda/_/uganda.py:1045` | build-time `Code -> Preferred Label` from `harmonize_food`; never reads `Aggregate Label` | Uganda build | unchanged; the file is still a hashed build input (§4) |
| precedent tests | `tests/test_gh833_uganda_aggregate_states.py` | state-word rule scoped to the six ruled families, bare name on harvest state, one Aggregate per Preferred Label, crop join, served conservation (`requires_s3`) | yes | extend: add the three families, pin Peas and Rice as held |
| precedent record | `Uganda/_/CONTENTS.org:1425-1580` ("`labels='Aggregate'` keeps processing states apart"); `:1554` names the five unruled families | before/after table, conserved total 726,299,304.83 UGX, join 126,432/134,164 crop and 42,957/46,918 sale rows | -- | extend (new dated section; correct the "not ruled on" line) |
| residual memo | `Uganda/_/PROCESSING_STATE_REVIEW.md` | binds the twelve cells; Peas 145 and Rice 110 name no state | -- | extend (record the ruling and the two holds) |
| Aggregate design | `.claude/skills/add-feature/food-acquired/SKILL.md:385` ("Designing the Aggregate Label"); `aggregate-labels/SKILL.md:9` (Uganda "175 fine items -> 90 groups") | bucket design and the API contract | -- | reuse; update the Uganda count |

## §3 Definitions & conventions in force
- `labels='Aggregate'` contract: `aggregate-labels/SKILL.md` "How `labels=X` resolves";
  `_relabel_j` docstring `country.py:4160-4196` (rename on `food_acquired`, sum on the
  derived tables, `Price` never summed, pass-through reported on `labels_unmatched`).
- The six-family rule and its naming: bare family name = harvest state; other states
  `<Family> (<state>)` named for the family's bare Aggregate string, not its Preferred
  spelling (`categorical_mapping.org:19-29`; precedent test
  `test_a_state_bucket_is_named_for_its_family`).  So Soybean's other bucket is
  `Soybean (...)`, not `Soybeans (...)`.
- Variety folds, state does not (`CONTENTS.org:1427-1433`).  Price magnitude does not
  license a fold (`CONTENTS.org:1489`).
- Crop `condition`: physical state at harvest, not summable across levels
  (`categorical_mapping.org:872-893`; `data_scheme.yml` crop_production comment).

## §4 Invariants & assumptions
- STANDING.md §4.
- Each Preferred Label has exactly one Aggregate (`_relabel_j` is last-row-wins;
  precedent `test_every_preferred_label_has_one_aggregate`).
- `harmonize_crop`'s `Beans`, `Ginger` and `Soybean` must remain strings of the food
  Aggregate column, so the crop join keeps its counts (precedent `TestTheCropJoin`).
- Peas (145/162) and Rice (110/1101/1102/1103) keep one bucket each (held by the ruling).
- Cache: `categorical_mapping.org` is a hashed build-time `*.org` input (CLAUDE.md
  "Automatic content-hash staleness"), so every Uganda L2-country and L2-wave hash
  moves, as the precedent recorded (27/27 and 216/216, 0 elsewhere, 0 of 38 build
  fingerprints, `af5b4aa43`).  `CONTENTS.org`, the `.md` memo, the skill and the test are
  not hashed.  No other Uganda config file is touched.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| the split | extend the `Aggregate Label` column (three cells) | the precedent's mechanism; `_relabel_j` and the derived tables do the rest |
| harvest state per family | reuse the crop `condition` counts of `crop_production` | the ruling names this check |
| conserved totals, join counts | reuse the precedent's measurements (served `food_expenditures` / `food_quantities` sums; crop and sale rows whose `j` is on the food Aggregate axis) | comparability with `CONTENTS.org:1453`, `:1470` |
| tests | extend the precedent test module | it already holds the rule, scoped by family |

## §6 Open questions for the human
- None blocking.  Peas and Rice wait for evidence on codes 145 and 110 (ruling).
- Measured, not decided here: a third of bean crop rows are fresh or green (9,771 of
  28,538; `fresh_in_pods` 8,422) and now meet dry food beans only; the crop's own state
  is its `condition` (as for Maize).
- Leads for the held families, not acted on: code 145's released Stata label reads
  `Peas (fresh)` from 2010-11 (`peas`/`Peas` before, when 162 does not exist), and the
  same label set is wrong on code 143; Rice codes 1101-1103 are in no wave's food file.

---
### Phase 3 -- verification (fill at task end)
- `harmonize_food` cells 140, 1353, 1761 -- OK (anchored on §2, §3): the precedent's
  mechanism; bucket names follow the family's bare Aggregate (`Soybean (fresh)`).
- Bare names on the harvest state -- OK (§4): crop `condition` counts, Beans 17,919 dry
  vs 9,771 fresh/green, Soybean 1,580 vs 45, Ginger 10 fresh; the pooled join is
  unchanged at 126,432/134,164 crop and 42,957/46,918 sale rows.
- One Aggregate per Preferred Label; Peas and Rice one bucket each -- OK (§4), tested.
- Conservation -- OK (§3): `food_expenditures` 726,299,304.83 and `food_quantities`
  89,099,532.79 under both labelings; Aggregate rows outside the three families are
  frame-equal to base, and inside them each key re-sums to the old bucket.
- Default reads -- OK: `sample`, `crop_production`, `food_acquired`,
  `food_expenditures`, `food_quantities`, `food_prices` frame-equal to base.
- Cold equals warm -- OK: nine reads of a cold candidate root and a second-process
  warm read are frame-equal.
- Feature -- OK (§3 contract): `Feature(...)(['Uganda'], labels='Aggregate')` for
  `food_acquired` and `food_expenditures` assembles with no `labels_unavailable` and no
  `labels_unmatched`; 89 `j`, 726,299,304.83 UGX.
- Tests -- OK (extend, §5): no reinvention; the precedent module carries the rule.
  Source-only 208 passed (base 194); the module with data 50 passed.
- Cache -- OK (§4): 28/28 Uganda country and 224/224 Uganda wave hashes move, 0 of
  528 / 2,069 elsewhere, 0 of 41 build-transform fingerprints.
