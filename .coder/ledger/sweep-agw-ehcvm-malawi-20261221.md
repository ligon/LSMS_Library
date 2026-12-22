# Prior-Art Ledger — sweep-agw-ehcvm-malawi-20261221 (issues 2203, 2202, 2214, 2195, 2193)

Lane: AgW EHCVM-Malawi (Sue).  Branch `sweep/agw-ehcvm-malawi-20261221`, base
`5b50bfdea`.  One commit per issue.  Nothing pushed, nothing written to GitHub.

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not
connect in this session (CONNECTION_CLOSED); `rg` / `grep` across call sites
were used instead (CLAUDE.md "Code intelligence" substitutes).

## §1 Task, restated

1. **#2203** — EHCVM `crop_production`: an unfinished harvest (the wave's
   "finished?" gate answered `Non`) with a recorded quantity is served without
   the `harvest-to-date` key in Burkina Faso 2018-19, Niger 2018-19 and Niger
   2021-22.  Apply the existing #1437 key (`ehcvm.stamp_harvest_to_date`), as
   Mali (3 waves) and Burkina 2014 / 2021-22 already do.  No new ruling.
2. **#2202** — Burkina Faso 2021-22 panel `crop_production`: 3 derived harvest
   totals (`harvest-from-dispositions`) sum past a stock answered Yes
   (`s16dq12 == 1`) with a blank amount (`s16dq13a`).  Ruled 2026-12-21:
   withhold them, served NA under a registered `withheld` key, as a 9999 is
   withheld (#1722, ruling 2026-12-01).
3. **#2214** (U11 part) — `plot_inputs.Value_purchased` (optional,
   monetary, canonical since #2123) for Niger EHCVM `s16bq09c` and Mali 2017-18
   seed `s11cq13`.  Mali `s7bq09c` was not ruled when the brief was written; it
   is the P8 item (5), a separate commit.
4. **#2195** — Malawi Module P (and, through the shared block, every G / P
   half): a harvest line with a recorded quantity and a blank crop code is
   dropped by `malawi._harvest_block`.  Serve it under the #1120 epistemic
   sentinel `unknown_crop`, with its own constructed `production_obs`.  The
   2016-17 `ag_p09a` 999999 is owned by `sweep/missing-code-decisions-20261221`
   (tier B decode, `Malawi/_/missing_codes.yml`, GH #2161): not duplicated here.
5. **#2214, ruling P8** (coordinator, 2026-12-21) — Mali 2017-18 `s7b` household
   purchase on ONE `plot_id='Farm-level'` row per `(i, input)` carrying
   `Purchased`, `Quantity_purchased` and `Value_purchased` (`s7bq09c`); plot rows
   keep application only.  Own commit, separate from U11.
6. **#2193, P11** (coordinator, 2026-12-21) — Malawi Module P `ag_p09_1`
   (fresh / dry) into the `condition_native` column (#1436 shape).  Keys, the
   sale attachment, quantities and the `condition` level do not move.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `stamp_harvest_to_date(frame, key)` | `lsms_library/ehcvm.py:1541` | keys rows with `finished == 'Non'` and a recorded Quantity | Burkina 2021-22, Benin, Togo, CIV tests | reuse (no `ehcvm.py` hunk) |
| `derive_harvest_to_date` | `ehcvm.py:1531` | identity; registry function | yes | reuse |
| Mali `stamp_harvest_to_date` / `inputs_harvest_to_date` | `Mali/_/mali.py:1227,1607` | Mali's own copy (3 waves) | `tests/test_gh1756_mali_partial_harvest_key.py` | model only |
| Burkina `inputs_harvest_to_date` (registry dispatcher) | `Burkina_Faso/2014/_/mapping.py:840` | 2014 itself, 2021-22 by `resolve_callable` | `test_gh824_burkina_2014_crop_production.py` | extend? (see §5) |
| `harvest_totals` / `derive_hh_crop_harvest_total` | `ehcvm.py:1559,1600` | qualifying (i, crop) pairs; placement single line / Farm-level | yes | reuse |
| Burkina `_dispositions` | `Burkina_Faso/2021-22/_/mapping.py:893` | s16d dispositions, 9999 records dropped | yes | extend (#2202) |
| Niger `_finish_crop_production` | `Niger/_/niger.py:734` | shared tail; drops crop-NA rows, keep list has no `finished` / `Derivation` | yes | NOT edited (would move ECVMA hashes) |
| Niger `_finish_with_acquisition` | `Niger/2018-19/_/plot_inputs.py`, `2021-22/_/plot_inputs.py` | attaches EHCVM acquisition columns after the tail, by position | yes | extend (#2214) |
| Mali `plot_inputs_finalize` | `Mali/_/mali.py:1711` | fixed column dict + collapse on (t,i,plot_id,input,crop) | yes | extend (#2214) |
| Uganda `Value_purchased` | commit `3d6244023`, `Uganda/_/uganda.py` | U11 template: as recorded, summed with quantities in the collapse, admits no row | `tests/test_gh2123_uganda_value_purchased.py` | model |
| `Value_purchased` canonical | `lsms_library/data_info.yml:2082` | optional, monetary | — | reuse |
| `currency._DEFAULT_MONETARY['plot_inputs']` | `lsms_library/currency.py:116` | already lists `Value_purchased` | — | reuse |
| `_harvest_block` | `Malawi/_/malawi.py:1609` | G/P reshape; drop at the `keep` line (crop NA and code NA) | yes | extend (#2195) |
| `_seed_source_reference` | `Malawi/_/malawi.py:4261` | sidecar-bound source reference `relative@dvc:name:hash` | yes | reuse (#2195) |
| Nigeria `_crop_line_observations` | `Nigeria/_/nigeria.py:1042` | `missing-id:row:<ref>:<n>` precedent | yes | model |

## §3 Definitions & conventions in force

- `production_obs` grammar: `lsms_library/data_info.yml:40-52` ("Missing IDs use
  missing-id:row:...").
- `unknown_crop`: `data_info.yml:298-305` (#1120 / #1119) -- a crop-specific
  record whose crop the survey did not record; CONSUMER RULE: exclude and report.
- Derived values: CLAUDE.md "Derived Values"; withheld precedents
  `Mali::plot_inputs::tonne-code-withheld` (key on the row, Quantity NA),
  `Burkina_Faso::cluster_features::copied-grappe-gps-withheld` (`rows: 0`).
- `Value_purchased`: NA where no payment is recorded, 0 where 0 (`data_info.yml:2082`).

## §4 Invariants & assumptions

- EHCVM variable-number flip: 2018-19 gate `s16cq10`, share `s16cq11`, quantity
  `s16cq12a`; 2021-22 gate `s16cq11`, share `s16cq12`, quantity `s16cq16a`.
- Niger convention: `niger.py` is shared with ECVMA 2011-12 / 2014-15; an edit
  there moves those waves' hashes.  Attach EHCVM-only columns in wave scripts.
- Burkina 2021-22 `crop_production` reads the PANEL s16c / s16d only.

## §5 Reuse decision

- #2203: reuse `ehcvm.stamp_harvest_to_date` / `derive_harvest_to_date` and the
  existing `<C>::crop_production::harvest-to-date` keys (widen `waves:`); no
  `ehcvm.py` hunk.  Niger keyed in the wave scripts (not `niger.py`, shared with
  ECVMA).
- #2202: extend Burkina 2021-22 `mapping._dispositions` (kwarg
  `withhold_blank_stock`) and register one `withheld` key, the #1722 9999 pattern
  (row kept, Quantity NA, key on the row).
- #2214 U11: Uganda's `Value_purchased` (PR #2206) is the template; Niger attaches
  it with the other EHCVM acquisition columns after the shared tail; Mali carries
  it through `plot_inputs_finalize` as a money column (summed, unmasked, not content).
- #2214 P8: the EHCVM `Farm-level` marker (`mali.FARM_LEVEL`, already used by Mali
  2018-19 / 2021-22 EHCVM `plot_inputs`); no new machinery.
- #2195: the #1119 `unknown_crop` sentinel and the `missing-id:row:<ref>:<n>`
  grammar (`data_info.yml`); the source reference is `local_tools.source_fingerprint`
  of the file the wave script reads (`dvc:<name>:<sidecar hash>`, as Nigeria's
  `_crop_line_observations`), wrapped as `malawi.crop_source_fingerprint`, which
  refuses a file with no sidecar.
- #2193: the canonical optional `condition_native` column (#1436); the labels are
  read from the file's own value labels (`categories_only=True`).

## §6 Open questions for the human

No item stopped.  Choices this lane made where no ruling or precedent settled them,
offered for review.  **The maintainer ruled on items 1, 4b, 6 and 7-9 on 2026-12-21**
(the rulings follow each item; commits `ccb1d5232`, `6c223ee14`, `bb34f7ce3`).

1. **#2195, zero quantities.**  A blank-code line with a recorded 0 (2016-17: 47 in
   the cross-section, 25 in the panel) is still not served, while a coded line's 0
   is served.  Read as "no harvest of an unnamed crop", which carries no fact a
   consumer can use.  Alternative: serve them as `unknown_crop` with Quantity 0.
   **Ruled 2026-12-21: do not serve them; count them in CONTENTS** (72, all 2016-17:
   47 cross-section, 25 panel; `Malawi/_/CONTENTS.org`, `bb34f7ce3`).
2. **#2195, scope.**  The fix is in the shared `_harvest_block`, so the positive
   Module G lines of 2010-11 (4) are served too, not only Module P's.  Same
   sentinel, same grammar.
3. **#2203, Niger 2021-22 code 3 "Récolte nulle" with a quantity.**  8 lines answer
   "zero harvest" and still record a positive quantity.  Not keyed
   `harvest-to-date` (the gate is `Non` only, as #1437 reads it); served as recorded.
   A contradiction, not a partial harvest; possibly its own key.
4. **P8, the purchase unit.**  The Farm-level row carries `Quantity_purchased` with
   `u` NA: `s7bq09b` is not served, and some `(i, input)` groups sum lines recorded
   in different units (counted below).  Before P8 the plot row's application unit
   was implied, which was wrong too.  Serving `s7bq09b` would need a mixed-unit rule.
4b. **P8, a recorded "Non" is no longer served.**  Before P8, the household's s7b
   answer was copied onto applied plot rows whatever it was; 17,498 of the 37,318 plot
   rows that lose the copy carried `Purchased` False, from 7,195 `(i, input)` pairs.
   The finalizer's content rule (a `False` alone is no content) keeps only 2 of those
   pairs on a Farm-level row (they have a quantity), so for 7,193 pairs "applied but
   not bought" now reads the same as "not asked".  Option: keep the Farm-level row for
   a recorded Non where the household applied that input on some plot (exactly the
   7,193 pairs, the information served before); or for every s7b slot (about 42,000
   more rows, mostly inputs never used).  Not done: P8 says the row carries the
   purchase, and the content rule is the finalizer's.
   **Ruled 2026-12-21: keep a Farm-level "no" row** wherever the household applied
   the input on some plot and answered "did not buy" (`ccb1d5232`).  The ruling
   expected exactly the 7,193 pairs; its rule serves **7,597** = those 7,193 + 404
   organic pairs (Manure 125, Compost 68, Other organic 211) that the pre-P8 copy
   never reached, because their plot rows answer their own acquisition question
   (`'Achat'`): their 875 plot rows record 539 not bought and 336 bought beside the
   household's s7b "did not buy".  To serve only the 7,193, leave the three organic
   inputs out of `_applied_somewhere` (one line).  Flagged in the PR body.
5. **P8, Mali 2014-15.**  `Mali/2014-15/_/plot_inputs.py:223` copies the s2d household
   purchase onto each applied plot row in the same way.  Reported, not fixed (P8
   names 2017-18 only).  Every country with a `plot_inputs` builder was read (15).
   None other copies a household purchase across plots.
   - Malawi (`malawi.py:5058`) and Ethiopia (`ethiopia.py:3694`) attach a household
     seed purchase only where the crop's seed is on exactly one plot.
   - Niger, Tanzania, Nigeria and Uganda merge no purchase onto plot rows.
   - The EHCVM builders read the household `s16b` grid alone, at household grain
     (Benin, Burkina Faso 2018-19, CotedIvoire, Guinea-Bissau, Senegal, Togo).  So does
     Mali 2018-19 / 2021-22.
   - Burkina 2021-22 reports the parcel `s16a` slots beside the `s16b` Farm-level row,
     neither allocated nor summed.
   - GhanaLSS 1987-88 / 1988-89 places each answer at its own structural grain.
   - No YAML-path `plot_inputs` reads a purchase.
6. **U11 reach.**  Burkina Faso's and Mali's EHCVM `s16bq09c` are not in U11 and
   stay unread.  **Ruled 2026-12-21: a follow-up PR from this lane**, drafted after
   this PR opens; not built here.
7. **#2193, a group whose lines disagree.**  A served row whose source lines answer
   FRESH and DRY (or one answered, one blank) serves `condition_native` NA and is
   counted in `attrs['condition_native_mixed']`.  Measured: 1 group (2 lines) in
   2016-17, 2 (4) in 2019-20, 1 (2) in 2024-25, all with differing answers; no
   answer-beside-blank group.  Alternative: join the distinct answers.
   *Kept as is.*  After the ruling on item 8 the 2016-17 and 2024-25 groups (an
   answer beside a not-applicable line) count as answer-beside-blank; 2019-20's two
   still differ.
8. **#2193, code 3 `NOT APPLICABLE.`**  Served as a recorded answer (410 rows in
   2016-17, 332 in 2019-20, 718 in 2024-25), because it is the survey's own label and
   the ruling serves "the survey's own words".  It reads as a skip; the alternative is
   NA, like a blank.  The missing-code lane's tier A does not decode it (`ag_p09_1`
   also labels fresh / dry, so not every label is nonresponse).
   **Ruled 2026-12-21: serve it NA** (a skip, not a condition): 410 / 332 / 718 rows
   (`6c223ee14`).
9. **#2193, spelling.**  The 2016-17 cross-section serves `fresh` / `dry` and every
   other file `FRESH` / `DRY`, as the ruling's "in the survey's own words" reads.  A
   consumer comparing waves must fold case.  Alternative: one spelling per code.
   **Ruled 2026-12-21: fold case**; the words do not change.  Chosen: UPPER (`FRESH`
   / `DRY`, five of the six files), via `malawi._condition_word` (`6c223ee14`).

## Measurements

### Raw facts on base `5b50bfdea` (step agwem-facts1, `scripts-agwem/probe_facts.py`)

#2203, gate by code (label agrees: 1 Oui, 2 Non; 3 unlabelled `3.0` in 2018-19,
`Récolte nulle` in Niger 2021-22):

| file | rows | Non | Non + quantity | of which > 0 | code 3 + quantity > 0 |
|---|---:|---:|---:|---:|---:|
| Burkina 2018-19 s16c (`s16cq10`, `s16cq12a`) | 15,593 | 590 | 103 | 103 | 0 |
| Niger 2018-19 s16c | 13,719 | 48 | 25 | 25 | 0 |
| Niger 2021-22 s16c (`s16cq11`, `s16cq16a`) | 16,468 | 44 | 24 | 24 (kg 24) | 8 |

#2202: Burkina 2021-22 PANEL s16d, `s16dq12 == 1` and `s16dq13a` blank: 8 records
(all with a unit).  The cross-section file has 11 (9 with a unit), but
`crop_production` does not read it.  Sale gate `s16dq04 == 1` with blank
`s16dq05a`: 0.  Mali 2021-22 and Niger 2021-22: 0 stock-Yes-blank, 0 sale-Yes-blank.

#2214:

| | rows read | purchase Yes | value recorded | value 0 | Yes + value blank | value on No / not applied |
|---|---:|---:|---:|---:|---:|---:|
| Niger 2018-19 s16b (applied) | 13,401 | 4,557 | 4,557 | 0 | 0 | 0 / 0 |
| Niger 2021-22 s16b (applied) | 12,439 | 3,593 | 3,593 | 0 | 0 | 0 / 0 |
| Mali 2017-18 s11c (`s11cq12` / `s11cq13`) | 24,457 | 2,897 | 2,897 | 108 | 0 | 0 |

No code-shaped value (99 ... 9,999,999) in either Niger file or in `s11cq13`;
maxima 900,000 / 325,000 / 420,000 FCFA.

#2195, blank crop code by file (quantity read by default `get_dataframe`):

| wave / file | blank code | qty NA | qty 0 | qty > 0 (households) |
|---|---:|---:|---:|---:|
| 2010-11 G `ag_g0d` | 330 | 326 | 0 | 4 (3) |
| 2010-11 P `ag_p0d` | 6,734 | 6,732 | 0 | 2 (1) |
| 2013-14 G `ag_g0b` | 184 | 184 | 0 | 0 |
| 2013-14 P `ag_p0c` | 1,791 | 1,790 | 0 | 1 (1) |
| 2016-17 XS G | 531 | 531 | 0 | 0 |
| 2016-17 XS P `ag_p0c` | 292 | 222 | 47 | 23 (12) |
| 2016-17 Panel G | 0 | | | |
| 2016-17 Panel P `crop_code` | 100 | 44 | 25 | 31 (9) |
| 2019-20 XS/Panel G, P | 26 / 10 / 6 / 15 | all | 0 | 0 |
| 2024-25 XS/Panel G, P | 0 / 14 / 0 / 0 | all | 0 | 0 |

The issue's 23 / 31 positive counts reproduce exactly.  2024-25 has no blank-code
line with a quantity, so its raise (`malawi.py` `_crop_2024_perennial_harvest`)
never fires; left in place.

### Served, cold, private roots: base `5b50bfdea` against head

Every table of each country was built cold, and the frames were compared with
`assert_frame_equal` (`scripts-agwem/measure.py`, `compare.py`).

| country | head measured | tables | differ | what moved |
|---|---|---:|---|---|
| Burkina Faso | `3503da60c` (later commits: CONTENTS text only) | 24 | `crop_production` | 2018-19: `Derivation` on 103 rows (#2203). 2021-22: 3 rows (#2202, below). |
| Niger | `3503da60c` (no later Niger change) | 24 | `crop_production`, `plot_inputs` | `crop_production`: `Derivation` on 49 rows, 25 in 2018-19 and 24 in 2021-22, none in the ECVMA waves (#2203). `plot_inputs`: `Value_purchased` added; 97,353 rows; no other cell. |
| Mali | `1f68b051d` (no later Mali change) | 23 | `plot_inputs` | 2017-18 only: +12,816 Farm-level rows; `Purchased` on 37,318 and `Quantity_purchased` on 11,226 plot rows (P8); `Value_purchased` added (U11 + P8). Other waves unchanged apart from the NA column. |
| Malawi | `f2e8ce709` | 25 | `crop_production` | +61 rows `unknown_crop` (2010-11 6, 2013-14 1, 2016-17 54; #2195); `condition_native` added (#2193); no common row changed. |

All other tables are frame-equal.

- **#2203** Niger key sets on the 49 rows: `harvest-to-date` alone 16; with
  `survey-kg-estimate` 23; with `tia-grain-nsu` 9; with the sale keys 1.
- **#2202** The 3 rows, raw hhid → served `i`, by `(i, plot_id, crop)`:

  | row | base | head |
  |---|---|---|
  | 227034 → 227017 / 1_2 / Sorgho | Plat yorouba, 1.0, 3.0 kg, `emc-plate-kg + harvest-from-dispositions` | `Unknown`, NA, NA, `blank-stock-total-withheld` |
  | 235039 → 2350148 / 2_2 / Maïs | Plat yorouba, 15.0, 45.0 kg, the same two keys | `Unknown`, NA, NA, `blank-stock-total-withheld` |
  | 393096 → 393087 / 2_3 / Niébé | Kg, 4.0, `harvest-from-dispositions` | `Unknown`, NA, NA, `blank-stock-total-withheld` |

  The derived totals go from 3,955 to 3,952 (3,415 on a single line, 537
  Farm-level), and the plate-keyed rows from 1,232 to 1,230.  Each row's `u` key
  moves to its own s16c line's `Unknown`.  Mali and Niger 2021-22 s16d hold no
  stock-Yes-blank record (raw facts above), so they have none.
- **#2214 U11** `Value_purchased`:
  - Niger 2018-19: 4,557 rows, sum 43,182,485 FCFA, max 900,000.
  - Niger 2021-22: 3,593 rows, sum 26,316,935 FCFA, max 325,000.
  - In Niger every value is on a `Farm-level` row, and the ECVMA waves are NA.
  - Mali 2017-18 seed plot rows (`s11cq13`): 2,897 rows, sum 38,615,975 FCFA.
- **#2214 P8** (2017-18):
  - Farm-level rows by input: Manure 3,326, Urea 2,611, Herbicide 1,791, Other
    inorganic 1,399, DAP 1,103, Compost 975, Pesticide 796, NPK 441, Fungicide 274,
    Other organic 58, Other phytosanitary 42.
  - Of these, 12,814 are `Purchased` True and 2 False.  5,061 carry a
    `Value_purchased`, summing to 255,661,555 FCFA, which equals the raw `s7bq09c`
    total.
  - `Quantity_purchased` summed per household: before, 266,461 over 2,070
    households; after, 109,720 over 2,273.  That equals the raw `s7b` total, and
    all 2,273 households match.
  - 1,295 Farm-level rows match no applied plot row (525 with a quantity).
  - 5 `(i, input)` groups mix units.
  - 0 groups are lost to the code mask (99 ... 99999).
  - On the Farm-level rows, `crop` is `(not crop-specific)` and no index level is NA.
    `Feature('plot_inputs')(['Mali'])` serves 307,452 rows, the same as Country.  It
    includes the 12,816 Farm-level rows, at 109,720 and 255,661,555 FCFA.
- **#2195** `crop_code_missing` (2016-17): served positive 54, dropped zero 72,
  dropped with no quantity 797.  The largest quantity on an `unknown_crop` row is
  55.  The 2016-17 999999 is not on an `unknown_crop` row: it has a crop code.
  So the missing-code lane's decode does not change these counts, as the combined
  run below confirms.
- **#2193**: the counts are in `Malawi/_/CONTENTS.org` (2026-12-21 entry).  There
  are 197,008 rows on both sides, with an equal index and every other column
  frame-equal.

### The 2026-12-21 rulings, cold, private roots (step `agwem-rule`, `scripts-agwem/mrule.py`)

Built from `c762f6416` plus the ruling patch, compared with the `c762f6416` builds
(`agwem-hml`, `agwem-hmw`) and with base.

- **Mali `plot_inputs`** (ruling 1): 307,452 -> 315,049 rows.  +7,597 Farm-level
  rows, all 2017-18, all `Purchased` False, no `Quantity_purchased` or
  `Value_purchased`, `u` `Unknown`, `crop` `(not crop-specific)`.  Every common row is
  frame-equal; the columns are unchanged and `_recorded_answer` is not served.  By
  input: NPK 1,507, Other phytosanitary 1,233, DAP 1,133, Fungicide 1,091, Other
  inorganic 960, Pesticide 771, Urea 266, Herbicide 232, Other organic 211, Manure
  125, Compost 68.  Against the pre-P8 plot rows (`probe8.py`): 7,193 of the 7,195
  lost "Non" pairs come back (the other 2 already had a quantity row); the 404 extra
  are the organic pairs of §6 item 4b.  Some applied plot rows carry a quantity
  withheld by GH #1482 (`tonne-code-withheld`); they count as applied (the oracle test
  says so).  2017-18 Farm-level rows: 20,413 (12,814 True, 7,599 False), still
  109,720 / 255,661,555 FCFA.  `Feature('plot_inputs')(['Mali'])`: the same 315,049
  rows, 20,413 Farm-level rows and totals.  Against base: +20,413 rows, none lost.
- **Malawi `crop_production`** (ruling 2): 197,008 rows both sides, index equal, every
  column but `condition_native` frame-equal.  `condition_native` moves on
  `NOT APPLICABLE.` -> NA 410 / 332 / 718 (2016-17 / 2019-20 / 2024-25) and, in
  2016-17, `fresh` -> `FRESH` 2,341 and `dry` -> `DRY` 348.  Served now (perennial plot
  rows): 2016-17 FRESH 2,990, DRY 400, NA 1,577; 2019-20 7,366 / 728 / 1,316; 2024-25
  6,432 / 455 / 2,706.  No answer off a perennial plot row.  `unknown_crop` rows: 51 of
  the 54 answer (42 FRESH, 9 DRY).  Mixed groups (wave block, `probe4.py` /
  `probe6.py`): 2016-17 0 differ + 1 answer-beside-blank (2 lines), 2019-20 2 differ
  (4 lines), 2024-25 0 + 1 (2 lines).  2024-25 answered lines reaching the build:
  6,905 (6,065 cross-section, 840 panel).  Against base: +61 rows (#2195), no common
  column changed.
- **Ruling 3** is CONTENTS only.  `crop_code_missing.dropped_zero` = 72 (2016-17) and 0
  in 2019-20; every other file holds no blank-code line recording 0 (raw facts above).

### Hashes (stash-probe, `scripts-agwem/hashprobe.py`, base `5b50bfdea` vs `f2e8ce709`)

**At `bb34f7ce3` (after the rulings; step `agwem-hrule2`):** against `f2e8ce709`
(hash-identical to `c762f6416`) only Mali and Malawi move: table 50 of 559 (Malawi 26,
Mali 24), wave 252 of 2,345 (Malawi 156, Mali 96), `build_transforms_fingerprint` 0 of
45, `framework_imports_fingerprint` 0 of 38.  Against base the totals are unchanged
from the table below: 100 / 352 / 0 / 0, the same four countries.

| fingerprint | moved | by country |
|---|---|---|
| `Country._table_cache_hash` | 100 of 559 | Burkina Faso 25, Malawi 26, Mali 24, Niger 25 (every table of the four) |
| `Wave._input_hash` | 352 of 2,345 (30 `None` both sides) | listed by wave from the two JSONs: Burkina Faso 2018-19 25 and 2021-22 25 (2014: 0 of 25); Malawi 26 in each of its 6 waves; Mali 24 in each of its 4; Niger 2018-19 25 and 2021-22 25 (2011-12 and 2014-15: 0 of 25 each) |
| `build_transforms_fingerprint` | 0 of 45 | |
| `framework_imports_fingerprint` | 0 of 38 | |

Two positive controls were run on the same head:

- One statement appended to `Uganda/_/uganda.py` moves Uganda's 28 tables and
  224 waves, and nothing else.
- A no-op statement in `local_tools.df_data_grabber` and in
  `transformations.food_kg_factors` moves `build_transforms_fingerprint` 45 of 45
  and `framework_imports_fingerprint` 13 of 38.

### Tests

- The broad country set (`scripts-agwem/broad2_tests.txt`, 292 files plus the 2
  new ones): 6,884 passed and 5 skipped at base `5b50bfdea`; 6,970 passed, 4
  skipped and 0 failed at head `f2e8ce709`.
- After the rulings (steps `agwem-rule2`, `agwem-rule5`, at `c762f6416` + the ruling
  patch): the Mali / Malawi set (28 files) 1,228 passed, 5 skipped and 5 errors, all
  five the new P8 oracle's fixture (a categorical lookup needs the script dir as cwd).
  Fixed, the P8 file is 11 of 11 (`agwem-rule5`).
  On the merged tree: see "Development merged" below.
- Mutants, each killed:

  | item | mutant | failed |
  |---|---|---:|
  | #2203 | Burkina gate swap | 4 |
  | #2203 | Niger 2021-22 by position | 4 |
  | #2202 | withhold off | 4 |
  | U11 | Niger wrong value column | 2 |
  | U11 | Mali money masked as code | 1 |
  | #2195 | fix off | 11 |
  | P8 | no Farm-level rows | 3 |
  | P8 | `s7bq09a` read as the value | 2 |
  | ruling 1 | finalizer ignores the marker | 2 |
  | ruling 1 | every "did not buy" marked (applied or not) | 2 |
  | ruling 1 | no "did not buy" marked | 2 |
  | ruling 2 | not applicable served | 11 |
  | ruling 2 | case not folded | 4 |
  | #2193 | first answer wins on a disagreeing group | 1 |
  | #2193 | 2019-20 answer not read | 1 |

### Development merged (2026-12-21)

GitHub `development` was cloned to `/local/job43405246/gh-dev-agwem` (head
`7b85e5e52`: #2223, #2232, #2213, #2227, #2233 merged).  `git merge-tree` against
`bb34f7ce3` was clean, and the merge commit is `1e83f8f7f` (no conflicts; it was
published to the mirror by running the post-commit hook by hand, since `git merge`
does not run it).  `git diff --check 7b85e5e52...HEAD` is clean.

- **Tests on the merged tree** (step `agwem-mbroad`, `scripts-agwem/broad3_tests.txt`:
  the broad country set, every test file development added or changed since
  `5b50bfdea`, and the new ones, 328 files): **8,190 passed, 7 skipped, 0 failed**.
- **Merge-tree at `1e83f8f7f`** against every lane head in the mirror
  (`scripts-agwem/runmt2.sh`): clean or already an ancestor, except
  - `sweep/agw-framework-small-20261221` (#2235, `fc15025b2`) and
    `sweep/framework-small-20261221` (`c6ec464b2`): `tests/test_gh1190_selected_farm_carrier.py`,
    the known `added|=` conflict.  Resolution in the PR body, checked on the node
    (`scripts-agwem/runres2235.sh`): 208 passed.
  - `sweep/crop-kg-20261221` (`a1538fa06`) and `sweep/framework-20261220`
    (`e87340a2c`): they conflict with `7b85e5e52` itself in the same files, and are
    clean against `bb34f7ce3` (`scripts-agwem/runmt4.sh`).  Not this branch's.
- **At `a57c9ff27`** (merged head plus a docstring fix): Mali `plot_inputs` and Malawi
  `crop_production` rebuilt cold (step `agwem-mmeas`) are frame-equal to the ruling
  builds above (315,049 and 197,008 rows), so the merge moved neither.
- **GitHub `development` moved to `05f3ea86f` after the merge** (#2239, plot_labor
  registry keys for Mali, Burkina Faso and Niger; it shares `mali.py` and three
  `CONTENTS.org` with this branch).  `git merge-tree` against it is clean; #2239's head
  `2d9753060` merged into `a57c9ff27` without committing, with the Mali / Niger /
  Burkina tests, #2239's three test files and `test_gh1190` (step `agwem-c2239`): 614
  passed.  Not merged in: the ruling named `7b85e5e52`.
- The 7 skips of the merged-tree run are not named (`-rfE`); base and the pre-merge head
  skipped 5 and 4 of the 294-file set, all cache-warmth skips where named.

### Merge-tree (read-only; `git merge-tree --write-tree <other> HEAD`, at `f2e8ce709` and again at `c762f6416`)

Clean (rc 0) against:

- `8034b77db`, and the mirror's `development` `094e4e68c`.
- missing-code-decisions `f7704b042`; the local ref was `428dd4944`, also clean.
- crop-disposition `7cdf5c480`, ehcvm-b `7c946b393`, crop-kg `234c5a224`.
- ehcvm-a `b95f77bdb`, ehcvm-a-followup `eb03a8504`, agw-nigeria-niger `efb771f8c`.
- nigeria-niger `ef887cb04`, malawi-ethiopia `0d47d3c40`, crop-disposition-note `4fe04453b`.

Shared files:

- missing-code: four `CONTENTS.org`, `test_gh637_malawi_tail.py`,
  `test_niger_crop_survey_kg.py`.
- crop-disposition: Burkina 2021-22 `mapping.py`, Burkina `data_scheme.yml` /
  `derivations.yml` / `CONTENTS.org`, Mali `CONTENTS.org` / `data_scheme.yml`,
  `test_gh1190_selected_farm_carrier.py`.
- agw-nigeria-niger: Mali and Niger `CONTENTS.org`, Niger `data_scheme.yml`.
- ehcvm-a-followup: Mali `CONTENTS.org`.
- ehcvm-b: Burkina `CONTENTS.org`.
- crop-kg: four `CONTENTS.org`.

Two semantic checks merged a branch into a throwaway node clone without
committing (`scripts-agwem/runcombo.sh`) and ran the shared and adjacent tests:

- missing-code-decisions (`06d3a9ccc` at the time): 729 passed.
- crop-disposition `7cdf5c480`: 561 passed.

## Draft PR body (unposted)

````markdown
AgW EHCVM-Malawi lane: five items, one or more commits each, on `sweep/agw-ehcvm-malawi-20261221` (base `5b50bfdea`), with the maintainer's rulings of 2026-12-21 as new commits and GitHub `development` `7b85e5e52` merged in (merge commit, no conflicts).

Resolves #2202
Addresses #2203
Addresses #2214
Addresses #2195
Addresses #2193

## Read first: ruling 1 serves 7,597 pairs, not the expected 7,193

The P8 ruling "keep a Farm-level 'no' row" said it "restores exactly the 7,193 pairs".  Its rule, applied as written ("applied the input on some plot" + "did not buy" in s7b), serves **7,597 = those 7,193 + 404 organic pairs** (Manure 125, Compost 68, Other organic 211).  The pre-P8 copy never reached those 404, because their plot rows answer their own acquisition question (`'Achat'`).  Their 875 plot rows record 539 not bought and 336 bought (`'Achat'`) beside the household's s7b "did not buy" for the same `(i, input)`: two questions at two grains, both served as recorded.  To serve only the 7,193, leave Manure, Compost and Other organic out of `_applied_somewhere` in `Mali/2017-18/_/plot_inputs.py` (one line).

## What changes

- **#2203**: EHCVM unfinished harvests.  In Burkina Faso 2018-19 and Niger 2018-19 / 2021-22, a positive quantity on a line whose "finished?" gate is `Non` now carries the existing #1437 key `<C>::crop_production::harvest-to-date` (`ehcvm.stamp_harvest_to_date`), as Mali and Burkina 2014 / 2021-22 already do.  103 + 25 + 24 rows gain the key; nothing else moves.  Niger is keyed in its EHCVM wave scripts, so the ECVMA waves' hashes do not move.  (`534579cfb` carried early #2202 / U11 text; `ba843a3ec` removes it.)
- **#2202**: Burkina 2021-22 panel (ruling 2026-12-21, withhold).
  - A derived harvest total that would sum past a stock answered Yes with a blank amount is no longer formed.  The 3 rows are served with Quantity NA under `Burkina_Faso::crop_production::blank-stock-total-withheld`, the #1722 9999 pattern.
  - Derived totals go from 3,955 to 3,952.
  - Mali and Niger 2021-22 have no such record.
- **#2214, U11**: `plot_inputs.Value_purchased`, optional and monetary, from Niger EHCVM `s16bq09c` (Farm-level rows; 4,557 rows in 2018-19, 3,593 in 2021-22) and Mali 2017-18 seed `s11cq13` (2,897 plot rows).
- **#2214, P8**: Mali 2017-18 `s7b`.
  - The household purchase is served once, on one `plot_id='Farm-level'` row per `(i, input)`, carrying `Purchased`, `Quantity_purchased` and `Value_purchased` (`s7bq09c`).
  - Before, it was copied onto every applied plot row: `Quantity_purchased` summed over plots was 266,461, and it is now 109,720, which equals the raw `s7b` total for every household.
  - Ruling 2026-12-21 (`ccb1d5232`): a recorded "did not buy" for an input the household applied on some plot is served on its Farm-level row with `Purchased` False (7,597 rows, see above).  2017-18 now has 20,413 Farm-level rows: 12,814 True, 7,599 False.
- **#2195**: Malawi Modules G / P.  A positive harvest line with a blank crop code is served as `unknown_crop` (the #1119 sentinel), with `production_obs` `missing-id:row:<dvc:file:sidecar>:<row>`.  That is 61 rows: 2010-11 6, 2013-14 1, 2016-17 54.  It was dropped before.  Ruling 2026-12-21 (`bb34f7ce3`): the 72 blank-code lines recording 0 (all 2016-17: 47 cross-section, 25 panel) stay unserved and are counted in `Malawi/_/CONTENTS.org`.
- **#2193**: Malawi Module P `ag_p09_1` in the `condition_native` column (ruling P11).  Ruling 2026-12-21 (`6c223ee14`): the not-applicable code is a skip and is served NA (410 / 332 / 718 rows in 2016-17 / 2019-20 / 2024-25), and case is folded.  The case chosen is **UPPER** (`FRESH` / `DRY`, the spelling of five of the six files; only the 2016-17 cross-section's 2,341 `fresh` and 348 `dry` change).  Answered rows: 3,390 / 8,094 / 6,887.  2010-11 and 2013-14 do not ask, and are NA.  Keys, quantities, sales and `condition` do not move.

## Measured

Cold, in private roots, base `5b50bfdea` against head, every table of Burkina Faso, Niger, Mali and Malawi: only the rows and columns above move, and every other table is frame-equal.  The rulings were re-measured cold against `c762f6416` (the pre-ruling head): Mali `plot_inputs` gains exactly the 7,597 Farm-level rows and no other cell moves; Malawi `crop_production` moves only `condition_native`, on the rows named above.  `Feature('plot_inputs')(['Mali'])` agrees with Country (315,049 rows, the same Farm-level rows and totals).

Hashes at `bb34f7ce3`: against base, `Country._table_cache_hash` 100 / 559 and `Wave._input_hash` 352 / 2,345, all in Burkina Faso, Niger, Mali and Malawi; `build_transforms_fingerprint` 0 / 45; `framework_imports_fingerprint` 0 / 38.  The rulings move only Mali and Malawi (50 tables, 252 waves).  The positive controls moved the expected sets.

Tests: see the ledger.  On the merged tree (`1e83f8f7f`), the broad country set plus every test development changed: 8,190 passed, 7 skipped, 0 failed (328 files).  There are new tests for every item and ruling, and each mutant listed in the ledger is killed.

## Merge note: PR #2235 conflicts in `tests/test_gh1190_selected_farm_carrier.py`

Keep both.  Close the `added|=` set with #2235's #2031 names, then add this PR's two `added|=` lines after it:

```python
            'derive_ihps_v_draw_ea','_ihps_panel_cover','inputs_ihps_v_draw_ea',
            # GH #2031 (ii) (ruling 2026-12-21, "type at the source"): the nine
            # native H answers served as text in every wave, read only by
            # _seed_acquisition_block (already exempt above).
            '_H_TEXT_ACROSS_WAVES','_as_recorded_text'}
    # GH #2195 (2026-12-21): the crop sentinel of a positive harvest with no crop code,
    # and the sidecar reference its production_obs names.  Read only by _harvest_block
    # (already exempt below) and the wave scripts.
    added|={'UNKNOWN_CROP','crop_source_fingerprint'}
    # GH #2193 (2026-12-21): Module P's fresh / dry answer, ag_p09_1, read into the
    # condition_native column.  Read only by _harvest_block and the crop callers above.
    added|={'P_CONDITION_NATIVE','p_condition_labels','_native_conditions','_condition_word'}
```

Whichever PR merges second applies it.  Checked: #2235's mirror head `fc15025b2` merged into this branch's merged head without committing, resolved this way, then `test_gh1190_selected_farm_carrier.py`, the four #2031 / #2184 / #2016 test files and this PR's #2193 / #2195 / #2214 / #1724 tests: 208 passed.  `sweep/framework-small-20261221` (`c6ec464b2`) has the same conflict, with the same resolution.

## Residual (not in this PR)

- #2203: the raw "finished?" status is not served on rows without a quantity.  The 8 Niger 2021-22 lines answering code 3 "Récolte nulle" with a positive quantity are served as recorded and not distinguished.
- #2214:
  - `s7bq09b`, the purchase unit, is not served; 5 `(i, input)` groups sum mixed units.
  - Mali 2014-15 still copies its `s2d` purchase onto applied plot rows.
  - Burkina Faso and Mali EHCVM `s16bq09c` are unread.  By ruling (2026-12-21) they go in a follow-up PR from this lane, drafted after this one opens.
- #2195: the 2016-17 `ag_p09a` 999999 is owned by `sweep/missing-code-decisions-20261221`.  The combined run passes.
- #2193: by ruling, a blank answer, a not-applicable answer and a wave that did not ask are all NA.  The waves that did not ask are documented in `Malawi/_/CONTENTS.org`.

Open choices and their rulings are listed in `.coder/ledger/sweep-agw-ehcvm-malawi-20261221.md` §6.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
````
